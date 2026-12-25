package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

type completionErrorBackend struct {
	backend.Backend
	err error
}

func (b completionErrorBackend) Complete(ctx context.Context, _ backend.LeaseRef, _ time.Time) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return b.err
}

func TestCompleteErrorsAreExplicit(t *testing.T) {
	token := strings.Repeat("x", 32)
	credentials, err := ParseCredentials([]byte(fmt.Sprintf(`{"credentials":[{"id":"worker","tokenSha256":%q,"roles":["worker"]}]}`, HashToken(token))))
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded, errors.New("storage failed")} {
		for _, cancelled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/cancelled=%v", failure, cancelled), func(t *testing.T) {
				engine := NewEngine(Config{Backend: completionErrorBackend{memory.New(), failure}})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if cancelled {
					cancel()
				}
				request := httptest.NewRequest(http.MethodPost, "/v1/jobs/job/leases/lease/complete", strings.NewReader(`{}`)).WithContext(ctx)
				request.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				NewHandler(engine, credentials, nil).ServeHTTP(response, request)
				if response.Code != 503 || !strings.Contains(response.Body.String(), kiq.CodeUnavailable) {
					t.Fatalf("%d %s", response.Code, response.Body)
				}
			})
		}
	}
}

func TestConfigValidationAndZeroDefaults(t *testing.T) {
	for _, config := range []Config{{ArgsLimit: -1}, {ListBytes: -1}, {CompletedRetention: -1}, {DeadRetention: -1}, {TickInterval: -1}, {WorkerTTL: -1}} {
		if config.Validate() == nil {
			t.Fatalf("accepted %#v", config)
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Error("NewEngine accepted invalid config")
				}
			}()
			NewEngine(config)
		}()
	}
	engine := NewEngine(Config{Backend: memory.New()})
	if engine.config.ArgsLimit != kiq.DefaultArgsLimit || engine.config.CompletedRetention != DefaultCompletedRetention || engine.config.DeadRetention != DefaultDeadRetention || engine.config.TickInterval != DefaultTickInterval || engine.config.WorkerTTL != DefaultWorkerTTL {
		t.Fatalf("defaults: %#v", engine.config)
	}
	if _, err := engine.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type retryAttemptBackend struct {
	backend.Backend
	attempt int
	failure backend.Failure
}

func (b *retryAttemptBackend) Get(context.Context, string) (kiq.Job, error) {
	return kiq.Job{Attempt: b.attempt}, nil
}
func (b *retryAttemptBackend) Fail(_ context.Context, _ backend.LeaseRef, f backend.Failure) (kiq.State, error) {
	b.failure = f
	return kiq.StateRetrying, nil
}
func TestHighAttemptsRetryInFuture(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, attempt := range []int{309, 310, 1000} {
		b := &retryAttemptBackend{attempt: attempt}
		e := NewEngine(Config{Backend: b, Now: func() time.Time { return now }})
		if _, err := e.Fail(context.Background(), backend.LeaseRef{}, kiq.FailRequest{Code: "error", Retryable: true}); err != nil {
			t.Fatal(err)
		}
		retry := b.failure.RetryAt
		if retry == nil || !retry.After(now) || retry.After(now.Add(kiq.MaxBackoff)) {
			t.Fatalf("attempt %d retry %v", attempt, retry)
		}
	}
}
