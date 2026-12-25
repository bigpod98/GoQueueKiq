package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/worker"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errorBody struct{ err error }

func (b errorBody) Read([]byte) (int, error) { return 0, b.err }
func (errorBody) Close() error               { return nil }

func TestLeaseErrorsRedacted(t *testing.T) {
	lease := strings.Repeat("abcdef", 10)
	for _, kind := range []string{"transport", "timeout", "body"} {
		t.Run(kind, func(t *testing.T) {
			sentinel := errors.New("connection failed")
			if kind == "timeout" {
				sentinel = context.DeadlineExceeded
			}
			transport := transportFunc(func(r *http.Request) (*http.Response, error) {
				nested := &url.Error{Op: "Post", URL: r.URL.String(), Err: &url.Error{Op: "nested", URL: r.URL.String(), Err: sentinel}}
				if kind == "body" {
					return &http.Response{StatusCode: 200, Header: make(http.Header), Body: errorBody{nested}}, nil
				}
				return nil, nested
			})
			c, err := client.New("https://example.invalid", strings.Repeat("t", 32), client.Options{HTTPClient: &http.Client{Transport: transport}})
			if err != nil {
				t.Fatal(err)
			}
			for _, operation := range []struct {
				name string
				call func() error
			}{
				{"complete", func() error { return c.Complete(context.Background(), "job", lease) }},
				{"heartbeat", func() error {
					_, err := c.Heartbeat(context.Background(), "job", lease, kiq.HeartbeatRequest{})
					return err
				}},
				{"fail", func() error {
					_, err := c.Fail(context.Background(), "job", lease, kiq.FailRequest{Code: "error"})
					return err
				}},
				{"defer", func() error {
					_, err := c.Defer(context.Background(), "job", lease, kiq.DeferRequest{Code: "wait"})
					return err
				}},
			} {
				err := operation.call()
				if err == nil || strings.Contains(err.Error(), lease) || !strings.Contains(err.Error(), operation.name) {
					t.Fatalf("unsafe error: %v", err)
				}
				var urlErr *url.Error
				if !errors.As(err, &urlErr) || strings.Contains(urlErr.Error(), lease) {
					t.Fatalf("unsafe nested URL error: %v", urlErr)
				}
				if !errors.Is(err, sentinel) {
					t.Fatalf("lost cause: %v", err)
				}
				if !client.Temporary(err) {
					t.Fatalf("lost temporary classification: %v", err)
				}
				if kind == "timeout" {
					var timeout net.Error
					if !errors.As(err, &timeout) || !timeout.Timeout() {
						t.Fatalf("lost timeout classification: %v", err)
					}
				}
			}
		})
	}
}

func TestRealConnectionAndTimeoutRedaction(t *testing.T) {
	lease := strings.Repeat("deadcafe", 8)
	// Closing a listener gives a real connection failure without relying on an external host.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	c, err := client.New("http://"+address, strings.Repeat("t", 32), client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Complete(context.Background(), "job", lease)
	if err == nil || strings.Contains(err.Error(), lease) {
		t.Fatalf("connection: %v", err)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }))
	defer ts.Close()
	c, err = client.New(ts.URL, strings.Repeat("t", 32), client.Options{AllowHTTP: true, RequestTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	err = c.Complete(context.Background(), "job", lease)
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), lease) {
		t.Fatalf("timeout: %v", err)
	}
}

func TestOversizedLeaseResponseRedacted(t *testing.T) {
	lease := strings.Repeat("abcdef", 10)
	transport := transportFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(strings.Repeat(" ", 64)))}, nil
	})
	c, err := client.New("https://example.invalid", strings.Repeat("t", 32), client.Options{
		HTTPClient: &http.Client{Transport: transport}, MaxResponseBytes: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range []func() error{
		func() error {
			_, err := c.Heartbeat(context.Background(), "job", lease, kiq.HeartbeatRequest{LeaseSeconds: 60})
			return err
		},
		func() error {
			_, err := c.Fail(context.Background(), "job", lease, kiq.FailRequest{Code: "error"})
			return err
		},
		func() error {
			_, err := c.Defer(context.Background(), "job", lease, kiq.DeferRequest{Code: "wait"})
			return err
		},
	} {
		err := operation()
		if !errors.Is(err, client.ErrResponseTooLarge) || strings.Contains(err.Error(), lease) || !strings.Contains(err.Error(), "[redacted]") {
			t.Fatalf("unsafe size error: %v", err)
		}
	}
}

// logCapture signals only after the worker has rendered its client error.
type logCapture struct {
	bytes.Buffer
	logged chan struct{}
}

func (l *logCapture) Write(p []byte) (int, error) {
	n, err := l.Buffer.Write(p)
	if bytes.Contains(p, []byte("acknowledgement unconfirmed")) {
		select {
		case l.logged <- struct{}{}:
		default:
		}
	}
	return n, err
}

func TestWorkerLogRedaction(t *testing.T) {
	leaseID := strings.Repeat("cafe", 16)
	var fetched atomic.Bool
	transport := transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/v1/fetch" {
			if fetched.Swap(true) {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			data, _ := json.Marshal(kiq.Lease{Job: kiq.Job{ID: strings.Repeat("a", 32), Queue: "q", Type: "t", State: kiq.StateActive, Args: json.RawMessage(`null`)}, LeaseID: leaseID, Deadline: time.Now().Add(time.Minute), HeartbeatSeconds: 20})
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(data))}, nil
		}
		return nil, &url.Error{Op: "Post", URL: r.URL.String(), Err: context.Canceled}
	})
	c, err := client.New("https://example.invalid", strings.Repeat("t", 32), client.Options{HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	logs := &logCapture{logged: make(chan struct{}, 1)}
	w, err := worker.New(worker.Options{Client: c, Queues: []worker.Queue{{Name: "q"}}, Log: slog.New(slog.NewTextHandler(logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	worker.Handle(w, "t", func(context.Context, *worker.Job, any) error { return nil })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	select {
	case <-logs.logged:
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		t.Fatal("worker did not log acknowledgement error")
	}
	cancel()
	<-done
	if strings.Contains(logs.String(), leaseID) || !strings.Contains(logs.String(), "[redacted]") {
		t.Fatalf("unsafe worker log: %s", logs.String())
	}
}
