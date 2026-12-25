package redisbackend_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/redis/go-redis/v9"
)

// respFrame reads one complete RESP2 frame, preserving its wire encoding.
// The proxy forwards actual Redis replies; it never fabricates script results.
func respFrame(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 {
		return nil, fmt.Errorf("short RESP frame")
	}
	switch line[0] {
	case '*':
		n, err := strconv.Atoi(strings.TrimSpace(string(line[1:])))
		if err != nil {
			return nil, err
		}
		for i := 0; i < n; i++ {
			part, err := respFrame(r)
			if err != nil {
				return nil, err
			}
			line = append(line, part...)
		}
	case '$':
		n, err := strconv.Atoi(strings.TrimSpace(string(line[1:])))
		if err != nil {
			return nil, err
		}
		if n >= 0 {
			data := make([]byte, n+2)
			if _, err := io.ReadFull(r, data); err != nil {
				return nil, err
			}
			line = append(line, data...)
		}
	case '+', '-', ':':
	default:
		return nil, fmt.Errorf("unsupported RESP type %q", line[0])
	}
	return line, nil
}

// dropProxy drops one successful script reply after the transition committed,
// then permits go-redis to reconnect and replay. after runs between the writes.
func dropProxy(t *testing.T, upstream, identity string, after func()) (string, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var dropped atomic.Bool
	var calls atomic.Int32
	var wg sync.WaitGroup
	var conns sync.Map
	t.Cleanup(func() {
		_ = listener.Close()
		conns.Range(func(key, _ any) bool { _ = key.(net.Conn).Close(); return true })
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			conns.Store(client, true)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer client.Close()
				defer conns.Delete(client)
				server, err := net.Dial("tcp", upstream)
				if err != nil {
					return
				}
				defer server.Close()
				conns.Store(server, true)
				defer conns.Delete(server)
				in, out := bufio.NewReader(client), bufio.NewReader(server)
				for {
					request, err := respFrame(in)
					if err != nil {
						return
					}
					if _, err := server.Write(request); err != nil {
						return
					}
					reply, err := respFrame(out)
					if err != nil {
						return
					}
					target := bytes.Contains(bytes.ToLower(request), []byte("eval")) && bytes.Contains(request, []byte(identity))
					if target {
						calls.Add(1)
						// NOSCRIPT is harmless; drop only a successful transition.
						if reply[0] != '-' && dropped.CompareAndSwap(false, true) {
							after()
							return
						}
					}
					if _, err := client.Write(reply); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String(), &calls
}

func TestDroppedReplies(t *testing.T) {
	for _, operation := range []string{"claim", "enqueue", "unique-enqueue", "unique-collision"} {
		t.Run(operation, func(t *testing.T) {
			direct, _, prefix := open(t)
			t.Cleanup(func() { _ = direct.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			options, err := redis.ParseURL(os.Getenv("KIQ_TEST_REDIS_URL"))
			if err != nil {
				t.Fatal(err)
			}
			input := newJob("q", "", t0)
			if operation != "claim" && operation != "enqueue" {
				input.UniqueKey = "key"
			}
			req := backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)}
			identity := input.ID
			var original, active kiq.Job
			if operation == "claim" {
				identity = req.LeaseID
				input.RunAt = t0.Add(-time.Second) // deterministic priority ahead of the second job
				enqueue(t, direct, input)
				enqueue(t, direct, newJob("q", "", t0))
			}
			if operation == "unique-collision" {
				holder := newJob("q", input.UniqueKey, t0)
				original = enqueue(t, direct, holder)
			}
			done := make(chan struct{})
			address, calls := dropProxy(t, options.Addr, identity, func() {
				defer close(done)
				// This uses another connection while the first reply is lost.
				if operation == "claim" {
					active, err = direct.Get(ctx, input.ID)
				} else if operation == "unique-collision" {
					_, err = direct.Cancel(ctx, original.ID, t0)
					if err == nil {
						_, _, err = direct.Enqueue(ctx, newJob("q", input.UniqueKey, t0))
					}
				} else {
					active, _, err = direct.Claim(ctx, req)
				}
			})
			options.Addr = address
			options.Protocol = 2
			options.DisableIdentity = true
			options.MaxRetries = 3
			options.MinRetryBackoff = -1
			options.MaxRetryBackoff = -1
			through := redisbackend.New(redis.NewClient(options), redisbackend.Options{Prefix: prefix})
			t.Cleanup(func() { _ = through.Close() })
			waitAfter := func() {
				t.Helper()
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("reply was not dropped")
				}
			}
			if operation == "claim" {
				got, ok, callErr := through.Claim(ctx, req)
				waitAfter()
				if callErr != nil || !ok || !reflect.DeepEqual(got, active) {
					t.Fatalf("replayed claim: %+v %v %v; first %+v", got, ok, callErr, active)
				}
			} else {
				got, created, callErr := through.Enqueue(ctx, input)
				waitAfter()
				if operation == "unique-collision" {
					if callErr != nil || created || !reflect.DeepEqual(got, original) {
						t.Fatalf("collision: %+v %v %v", got, created, callErr)
					}
					if _, err := direct.Get(ctx, input.ID); err != backend.ErrNotFound {
						t.Fatalf("collision created a job: %v", err)
					}
				} else {
					if callErr != nil || !created || got.ID != input.ID || got.Attempt != 0 {
						t.Fatalf("enqueue: %+v %v %v", got, created, callErr)
					}
				}
			}
			if err != nil {
				t.Fatal("intervening transition:", err)
			}
			if calls.Load() < 2 {
				t.Fatalf("go-redis did not replay: %d script calls", calls.Load())
			}
			if operation != "unique-collision" {
				stored, err := direct.Get(ctx, input.ID)
				if err != nil || !reflect.DeepEqual(stored, active) {
					t.Fatalf("active job changed: %+v %v; want %+v", stored, err, active)
				}
				stats, err := direct.Stats(ctx)
				if err != nil || stats.States[kiq.StateActive] != 1 {
					t.Fatalf("indexes: %+v %v", stats, err)
				}
				wantPending := int64(0)
				if operation == "claim" {
					wantPending = 1
				}
				if stats.States[kiq.StatePending] != wantPending {
					t.Fatalf("pending index: %+v", stats)
				}
				if input.UniqueKey != "" {
					held, err := direct.GetByUniqueKey(ctx, input.UniqueKey)
					if err != nil || held.ID != active.ID {
						t.Fatalf("unique owner changed: %+v %v", held, err)
					}
				}
			}
		})
	}
}
