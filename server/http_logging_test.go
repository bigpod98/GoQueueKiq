package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

type loggingErrorBackend struct {
	backend.Backend
	err error
}

func (b loggingErrorBackend) Complete(context.Context, backend.LeaseRef, time.Time) error {
	return b.err
}

func (b loggingErrorBackend) Ping(context.Context) error { return b.err }

func loggingCredentials(t *testing.T) (*Credentials, string) {
	t.Helper()
	token := strings.Repeat("w", 32)
	credentials, err := ParseCredentials([]byte(fmt.Sprintf(`{"credentials":[{"id":"worker","tokenSha256":%q,"roles":["worker"]}]}`, HashToken(token))))
	if err != nil {
		t.Fatal(err)
	}
	return credentials, token
}

func assertUnavailable(t *testing.T, response *httptest.ResponseRecorder) {
	t.Helper()
	var body kiq.ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusServiceUnavailable || body.Error != kiq.CodeUnavailable {
		t.Fatalf("response = %d %s", response.Code, response.Body)
	}
}

func TestHTTPContextFailureLogging(t *testing.T) {
	credentials, token := loggingCredentials(t)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelDeadline()
	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/v1/jobs/job/leases/lease/complete"},
		{http.MethodGet, "/readyz"},
	} {
		for _, test := range []struct {
			name string
			ctx  context.Context
			err  error
			log  bool
		}{
			{"cancelled", cancelled, context.Canceled, false},
			{"wrapped cancellation", cancelled, fmt.Errorf("backend: %w", context.Canceled), false},
			{"expired request", expired, fmt.Errorf("backend: %w", context.DeadlineExceeded), false},
			{"backend cancellation", context.Background(), context.Canceled, true},
			{"backend timeout", context.Background(), fmt.Errorf("backend: %w", context.DeadlineExceeded), true},
			{"backend failure", context.Background(), errors.New("storage failed"), true},
			{"backend failure after cancellation", cancelled, errors.New("storage failed"), true},
		} {
			t.Run(route.path+"/"+test.name, func(t *testing.T) {
				var logs bytes.Buffer
				logger := slog.New(slog.NewJSONHandler(&logs, nil))
				engine := NewEngine(Config{Backend: loggingErrorBackend{memory.New(), test.err}, Log: logger})
				// A stopped fetch context must not hide failures on other routes.
				engine.StopFetching()
				request := httptest.NewRequest(route.method, route.path, strings.NewReader(`{}`)).WithContext(test.ctx)
				request.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				NewHandler(engine, credentials, logger).ServeHTTP(response, request)
				assertUnavailable(t, response)
				if got := logs.Len() > 0; got != test.log {
					t.Fatalf("logged = %v, want %v: %s", got, test.log, &logs)
				}
				if test.log && !strings.Contains(logs.String(), test.err.Error()) {
					t.Fatalf("log omitted backend error: %s", &logs)
				}
			})
		}
	}
}

type interruptedFetchBackend struct {
	backend.Backend
	started chan struct{}
	block   bool
	once    sync.Once
}

func (b *interruptedFetchBackend) Claim(ctx context.Context, claim backend.Claim) (kiq.Job, bool, error) {
	if b.block {
		b.once.Do(func() { close(b.started) })
		<-ctx.Done()
		return kiq.Job{}, false, fmt.Errorf("claim: %w", ctx.Err())
	}
	job, ok, err := b.Backend.Claim(ctx, claim)
	b.once.Do(func() { close(b.started) })
	return job, ok, err
}

func TestInterruptedFetchLogging(t *testing.T) {
	credentials, token := loggingCredentials(t)
	for _, shutdown := range []bool{false, true} {
		for _, block := range []bool{false, true} {
			t.Run(fmt.Sprintf("shutdown=%v/inBackend=%v", shutdown, block), func(t *testing.T) {
				var logs bytes.Buffer
				logger := slog.New(slog.NewJSONHandler(&logs, nil))
				started := make(chan struct{})
				engine := NewEngine(Config{Backend: &interruptedFetchBackend{Backend: memory.New(), started: started, block: block}, Log: logger})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				defer engine.StopFetching()
				request := httptest.NewRequest(http.MethodPost, "/v1/fetch", strings.NewReader(`{"queues":["q"],"waitSeconds":30}`)).WithContext(ctx)
				request.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					NewHandler(engine, credentials, logger).ServeHTTP(response, request)
					close(done)
				}()
				select {
				case <-started:
				case <-time.After(5 * time.Second):
					t.Fatal("fetch did not reach backend")
				}
				if shutdown {
					engine.StopFetching()
				} else {
					cancel()
				}
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("fetch did not stop")
				}
				assertUnavailable(t, response)
				if logs.Len() != 0 {
					t.Fatalf("expected interruption logged as backend failure: %s", &logs)
				}
			})
		}
	}
}

type interruptedPresenceBackend struct{ backend.Backend }

func (b interruptedPresenceBackend) RecordWorker(ctx context.Context, _ kiq.WorkerInfo) error {
	return fmt.Errorf("record worker: %w", ctx.Err())
}

func TestCancelledFetchPresenceLogging(t *testing.T) {
	credentials, token := loggingCredentials(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	engine := NewEngine(Config{Backend: interruptedPresenceBackend{memory.New()}, Log: logger})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodPost, "/v1/fetch", strings.NewReader(`{"queues":["q"],"waitSeconds":30}`)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	NewHandler(engine, credentials, logger).ServeHTTP(response, request)
	assertUnavailable(t, response)
	if logs.Len() != 0 {
		t.Fatalf("expected cancellation logged as backend failure: %s", &logs)
	}
}

type failingClaimBackend struct {
	backend.Backend
	leaseID string
}

func (b *failingClaimBackend) Claim(_ context.Context, claim backend.Claim) (kiq.Job, bool, error) {
	b.leaseID = claim.LeaseID
	return kiq.Job{}, false, fmt.Errorf("claim %s failed: %w", claim.LeaseID, backend.ErrOperationExpired)
}

func TestClaimFailureRedactsGeneratedLease(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	store := &failingClaimBackend{Backend: memory.New()}
	engine := NewEngine(Config{Backend: store, Log: logger})
	defer engine.StopFetching()
	request := kiq.FetchRequest{Queues: []string{"q"}}
	_, err := engine.Fetch(t.Context(), "worker", request)
	if !errors.Is(err, backend.ErrOperationExpired) || strings.Contains(err.Error(), store.leaseID) {
		t.Fatal("claim error lost classification or revealed a lease ID")
	}

	checkLog := func() {
		t.Helper()
		if strings.Contains(logs.String(), store.leaseID) || !strings.Contains(logs.String(), "claim [redacted] failed: operation replay window expired") {
			t.Fatal("missing or unredacted claim diagnostic")
		}
		logs.Reset()
	}
	c, err := NewLocalClient(engine, "local")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Fetch(t.Context(), request); err == nil || strings.Contains(err.Error(), store.leaseID) {
		t.Fatal("missing or unredacted local error")
	}
	checkLog()
	credentials, token := loggingCredentials(t)
	r := httptest.NewRequest(http.MethodPost, "/v1/fetch", strings.NewReader(`{"queues":["q"]}`))
	r.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	NewHandler(engine, credentials, logger).ServeHTTP(response, r)
	assertUnavailable(t, response)
	checkLog()
}
