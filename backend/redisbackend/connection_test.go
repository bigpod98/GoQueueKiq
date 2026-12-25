package redisbackend_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/redis/go-redis/v9"
)

func TestOpenInvalidURLRedactsCredentials(t *testing.T) {
	const secret = "fakeRedisPassword84"
	for _, raw := range []string{
		"redis://user:" + secret + "@localhost:bad/0",
		"redis://user:" + secret + "%zz@localhost/0",
		"redis://user:" + secret + "@localhost/%zz",
		"redis://user:" + secret + "@localhost/" + secret,
		"redis://user:" + secret + "@localhost/0?read_timeout=" + secret,
		"redis://user:" + secret + "@localhost/0?pool_size=" + secret,
		"redis://user:" + secret + "@localhost/0?pool_fifo=" + secret,
		"redis://user:" + secret + "@localhost/0?" + secret + "=bad",
	} {
		// Do not put the credential-bearing input in the subtest name or failure.
		_, err := redisbackend.Open(raw, redisbackend.Options{})
		if err == nil {
			t.Fatal("malformed URL accepted")
		}
		for chain := fmt.Errorf("startup: %w", err); chain != nil; chain = errors.Unwrap(chain) {
			if strings.Contains(fmt.Sprintf("%v %+v %#v", chain, chain, chain), secret) {
				t.Fatal("credential leaked in diagnostic or wrapped chain")
			}
		}
		if errors.Unwrap(err) != nil {
			t.Fatal("retained parser error")
		}
		if !strings.Contains(err.Error(), "redis URL:") {
			t.Fatalf("missing configuration context: %v", err)
		}
	}
}

// stalledConnection warms one real Redis connection through a proxy, then
// withholds replies. No server-wide pause or shared Redis state is needed.
func stalledConnection(t *testing.T, readTimeout string) (*redisbackend.Backend, <-chan struct{}) {
	t.Helper()
	raw := os.Getenv("KIQ_TEST_REDIS_URL")
	if raw == "" {
		t.Skip("KIQ_TEST_REDIS_URL is not set")
	}
	opt, err := redis.ParseURL(raw)
	if err != nil {
		t.Fatal(err)
	}
	if opt.Network != "tcp" || opt.TLSConfig != nil {
		t.Skip("stall proxy requires plain TCP Redis")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var stalled atomic.Bool
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		upstream, err := net.DialTimeout("tcp", opt.Addr, 2*time.Second)
		if err != nil {
			return
		}
		defer upstream.Close()
		// Also unblock a failed warm-up or a relay still waiting on Redis.
		go func() {
			<-release
			_ = conn.Close()
			_ = upstream.Close()
		}()
		done := make(chan struct{})
		go func() { _, _ = io.Copy(upstream, conn); close(done) }()
		defer func() { _ = conn.Close(); <-done }()
		buf := make([]byte, 32*1024)
		for {
			n, err := upstream.Read(buf)
			if n > 0 {
				if stalled.Load() {
					entered <- struct{}{}
					<-release
					return
				}
				if _, err := conn.Write(buf[:n]); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { close(release); _ = listener.Close(); wg.Wait() })
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Host = listener.Addr().String()
	q := parsed.Query()
	for key, value := range map[string]string{"pool_size": "1", "max_retries": "-1", "protocol": "2", "read_timeout": readTimeout} {
		q.Set(key, value)
	}
	parsed.RawQuery = q.Encode()
	b, err := redisbackend.Open(parsed.String(), redisbackend.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := b.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	stalled.Store(true)
	return b, entered
}

func TestOpenWarmedConnectionDeadline(t *testing.T) {
	b, _ := stalledConnection(t, "5s")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := b.Ping(ctx)
	elapsed := time.Since(start)
	var timeout net.Error
	if !errors.Is(err, context.DeadlineExceeded) && !(errors.As(err, &timeout) && timeout.Timeout()) {
		t.Fatalf("Ping: %v", err)
	}
	if elapsed < 70*time.Millisecond || elapsed > time.Second {
		t.Fatalf("deadline took %s", elapsed)
	}
}

func TestOpenStalledReadinessDeadline(t *testing.T) {
	b, _ := stalledConnection(t, "5s")
	handler := server.NewHandler(server.NewEngine(server.Config{Backend: b}), nil, nil)
	response := httptest.NewRecorder()
	start := time.Now()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("readiness status: %d", response.Code)
	}
	if elapsed := time.Since(start); elapsed < 1800*time.Millisecond || elapsed > 3500*time.Millisecond {
		t.Fatalf("readiness deadline took %s", elapsed)
	}
}

func TestOpenBlockedReadCancellation(t *testing.T) {
	b, entered := stalledConnection(t, "500ms")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.Ping(ctx) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read never stalled")
	}
	cancel()
	// With the current go-redis version, cancellation alone does not wake a
	// blocked read. The finite transport timeout still bounds it.
	select {
	case err := <-done:
		t.Fatalf("blocked read unexpectedly interrupted: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case err := <-done:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("blocked read: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("transport timeout did not bound read")
	}
	if err := b.Ping(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("already-cancelled Ping: %v", err)
	}
}
