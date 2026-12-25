package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// All worker operations go through the real HTTP client and server. The wrapper
// permits transport failures without giving workers access to backend state.
func outcomeHandler(t *testing.T, wrap func(http.Handler) http.Handler, now ...func() time.Time) (string, *server.Engine, http.Handler) {
	t.Helper()
	token := strings.Repeat("w", 32)
	credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(
		`{"credentials":[{"id":"worker","tokenSha256":%q,"roles":["admin"]}]}`,
		server.HashToken(token))))
	if err != nil {
		t.Fatal(err)
	}
	config := server.Config{Backend: memory.New()}
	if len(now) > 0 {
		config.Now = now[0]
	}
	engine := server.NewEngine(config)
	var handler http.Handler = server.NewHandler(engine, credentials, nil)
	if wrap != nil {
		handler = wrap(handler)
	}
	return token, engine, handler
}

func outcomeFixture(t *testing.T, wrap func(http.Handler) http.Handler, now ...func() time.Time) (*client.Client, *server.Engine, *Worker) {
	t.Helper()
	token, engine, handler := outcomeHandler(t, wrap, now...)
	httpServer := httptest.NewServer(handler)
	t.Cleanup(httpServer.Close)
	c, err := client.New(httpServer.URL, token, client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	w, err := New(Options{Client: c, Queues: []Queue{{Name: "default"}}, LeaseSeconds: kiq.MinLeaseSeconds, WaitSeconds: 1, ShutdownTimeout: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	return c, engine, w
}

// Keep HTTP delivery inside the synctest bubble so handler, heartbeat and
// report deadlines run on the same virtual clock without socket scheduling.
func timedOutcomeFixture(t *testing.T, wrap func(http.Handler) http.Handler, now ...func() time.Time) (*client.Client, *Worker) {
	t.Helper()
	token, _, handler := outcomeHandler(t, wrap, now...)
	transport := fetchTransportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			defer r.Body.Close()
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		return recorder.Result(), nil
	})
	c, err := client.New("https://kiqd.example", token, client.Options{HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	w, err := New(Options{Client: c, Queues: []Queue{{Name: "default"}}, LeaseSeconds: kiq.MinLeaseSeconds})
	if err != nil {
		t.Fatal(err)
	}
	return c, w
}

func claimOutcome(t *testing.T, c *client.Client, request kiq.EnqueueRequest) *kiq.Lease {
	t.Helper()
	request.Queue, request.Type = "default", "test"
	if _, err := c.Enqueue(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	lease, err := c.Fetch(context.Background(), kiq.FetchRequest{Queues: []string{"default"}, LeaseSeconds: kiq.MinLeaseSeconds})
	if err != nil || lease == nil {
		t.Fatalf("claim: %+v %v", lease, err)
	}
	return lease
}

func awaitOutcome(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not finish")
	}
}

func TestContextCauseOverridesEveryHandlerResult(t *testing.T) {
	for _, cause := range []string{"timeout", "cancelled", "shutdown", "lease_lost"} {
		for _, result := range []string{"nil", "error", "defer"} {
			t.Run(cause+"/"+result, func(t *testing.T) {
				t.Parallel()
				var reports atomic.Int32
				c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
						if strings.HasSuffix(r.URL.Path, "/heartbeat") && cause == "lease_lost" {
							rw.WriteHeader(http.StatusConflict)
							_ = json.NewEncoder(rw).Encode(kiq.ErrorResponse{Error: kiq.CodeLeaseLost})
							return
						}
						for _, suffix := range []string{"/complete", "/fail", "/defer"} {
							if strings.HasSuffix(r.URL.Path, suffix) {
								reports.Add(1)
							}
						}
						next.ServeHTTP(rw, r)
					})
				})
				request := kiq.EnqueueRequest{MaxAttempts: 1, UniqueKey: "outcome"}
				if cause == "timeout" {
					request.TimeoutSeconds = 1
				}
				lease := claimOutcome(t, c, request)
				parent, cancel := context.WithCancelCause(context.Background())
				defer cancel(nil)
				w.Handle("test", func(ctx context.Context, j *Job) error {
					if cause == "shutdown" {
						cancel(ErrShutdown)
					}
					if cause == "cancelled" {
						if _, err := c.Cancel(ctx, j.ID); err != nil {
							return err
						}
					}
					j.Progress(.5, "running") // trigger heartbeat without waiting for its timer
					<-ctx.Done()
					switch result {
					case "error":
						return errors.New("cleanup error")
					case "defer":
						return Defer("busy", time.Minute, nil)
					default:
						return nil
					}
				})
				done := make(chan struct{})
				go func() { w.execute(parent, lease); close(done) }()
				awaitOutcome(t, done)
				job, err := c.Get(context.Background(), lease.Job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if cause == "lease_lost" {
					if reports.Load() != 0 || job.State != kiq.StateActive {
						t.Fatalf("lost result reported: %+v reports=%d", job, reports.Load())
					}
					return
				}
				code, state := cause, kiq.StateDead
				if cause == "shutdown" {
					code = "worker_stopped"
				}
				if cause == "cancelled" {
					state = kiq.StateCancelled
				}
				if reports.Load() != 1 || job.State != state || job.Attempt != 1 || job.Deferrals != 0 || job.LastError == nil || job.LastError.Code != code {
					t.Fatalf("wrong outcome: %+v error=%+v reports=%d", job, job.LastError, reports.Load())
				}
				stats, err := c.Stats(context.Background())
				if err != nil || stats.Processed != 1 || stats.Failed != 1 || stats.Deferred != 0 {
					t.Fatalf("stats: %+v %v", stats, err)
				}
				if _, err := c.GetByUniqueKey(context.Background(), "outcome"); !client.IsCode(err, kiq.CodeNotFound) {
					t.Fatalf("key retained: %v", err)
				}
			})
		}
	}
}

func TestCleanupKeepsRenewingLease(t *testing.T) {
	beats := make(chan struct{}, 10)
	c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(rw, r)
			if strings.HasSuffix(r.URL.Path, "/heartbeat") {
				beats <- struct{}{}
			}
		})
	})
	lease := claimOutcome(t, c, kiq.EnqueueRequest{MaxAttempts: 1, TimeoutSeconds: 1})
	lease.HeartbeatSeconds = 1
	cleaning, release := make(chan struct{}), make(chan struct{})
	w.Handle("test", func(ctx context.Context, j *Job) error {
		<-ctx.Done()
		close(cleaning)
		<-release
		return nil
	})
	done := make(chan struct{})
	go func() { w.execute(context.Background(), lease); close(done) }()
	awaitOutcome(t, cleaning)
	// Two renewals guarantee one happened after cleanup began, even when the
	// first heartbeat and timeout fire together.
	for range 2 {
		awaitOutcome(t, beats)
	}
	select {
	case <-done:
		t.Fatal("reported before cleanup finished")
	default:
	}
	close(release)
	awaitOutcome(t, done)
}

func TestPermanentFetchErrorsDrainAndReturn(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			var fetches atomic.Int32
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/fetch") && fetches.Add(1) > 1 {
						rw.WriteHeader(status)
						_ = json.NewEncoder(rw).Encode(kiq.ErrorResponse{Error: "fetch_denied", Message: "fix configuration"})
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			w.options.Concurrency = 2
			response, err := c.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "test", MaxAttempts: 1})
			if err != nil {
				t.Fatal(err)
			}
			w.Handle("test", func(ctx context.Context, j *Job) error { <-ctx.Done(); return nil })
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err = w.Run(ctx)
			var apiError *client.Error
			if !errors.As(err, &apiError) || apiError.Status != status || !strings.Contains(err.Error(), "credentials") {
				t.Fatalf("Run error: %v", err)
			}
			job, err := c.Get(context.Background(), response.Job.ID)
			if err != nil || job.State != kiq.StateDead || job.LastError == nil || job.LastError.Code != "worker_stopped" {
				t.Fatalf("drain: %+v %v", job, err)
			}
		})
	}
}

func TestTransientFetchErrorRetries(t *testing.T) {
	for _, status := range []int{408, 429, 500, 503, 599} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			testTransientFetchStatus(t, status)
		})
	}
}

func testTransientFetchStatus(t *testing.T, status int) {
	t.Helper()
	var fetches atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	_, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/fetch") {
				if fetches.Add(1) == 1 {
					rw.WriteHeader(status)
					return
				}
				cancel()
				rw.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(rw, r)
		})
	})
	if err := w.Run(ctx); err != nil || fetches.Load() < 2 {
		t.Fatalf("transient fetch: %v calls=%d", err, fetches.Load())
	}
}

func TestUnknownTypesDeferForSupportingWorkersWithBound(t *testing.T) {
	var offset atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	c, engine, unsupported := outcomeFixture(t, nil, now)
	lease := claimOutcome(t, c, kiq.EnqueueRequest{MaxAttempts: 1, MaxDeferrals: 1})
	unsupported.execute(context.Background(), lease)
	job, err := c.Get(context.Background(), lease.Job.ID)
	if err != nil || job.State != kiq.StateDeferred || job.Attempt != 0 || job.Deferrals != 1 || job.LastDeferral == nil || job.LastDeferral.Code != "unknown_job_type" || job.RunAt.Before(now().Add(29*time.Second)) {
		t.Fatalf("unsupported claim: %+v %v", job, err)
	}
	advance := func() {
		offset.Add(int64(31 * time.Second))
		if _, err := engine.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	claim := func() *kiq.Lease {
		l, err := c.Fetch(context.Background(), kiq.FetchRequest{Queues: []string{"default"}, LeaseSeconds: kiq.MinLeaseSeconds})
		if err != nil || l == nil {
			t.Fatalf("claim: %+v %v", l, err)
		}
		return l
	}
	advance()
	supported, err := New(unsupported.options)
	if err != nil {
		t.Fatal(err)
	}
	supported.Handle("test", func(context.Context, *Job) error { return nil })
	supported.execute(context.Background(), claim())
	job, err = c.Get(context.Background(), lease.Job.ID)
	if err != nil || job.State != kiq.StateCompleted || job.Attempt != 1 || job.Deferrals != 1 {
		t.Fatalf("supporting worker: %+v %v", job, err)
	}

	// When no supporting worker takes over, deferrals still terminate at the
	// explicit budget instead of cycling forever or spending delivery attempts.
	lease = claimOutcome(t, c, kiq.EnqueueRequest{MaxAttempts: 1, MaxDeferrals: 1})
	unsupported.execute(context.Background(), lease)
	advance()
	unsupported.execute(context.Background(), claim())
	job, err = c.Get(context.Background(), lease.Job.ID)
	if err != nil || job.State != kiq.StateDead || job.Attempt != 1 || job.Deferrals != 2 || job.LastError == nil || job.LastError.Code != "unknown_job_type" {
		t.Fatalf("deferral bound: %+v %v", job, err)
	}
}

func TestShutdownConsumesFinalClaim(t *testing.T) {
	for _, limit := range []int{1, 3} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			c, engine, w := outcomeFixture(t, nil)
			lease := claimOutcome(t, c, kiq.EnqueueRequest{MaxAttempts: limit})
			for attempt := 1; attempt < limit; attempt++ {
				zero := 0
				if _, err := c.Fail(context.Background(), lease.Job.ID, lease.LeaseID, kiq.FailRequest{Code: "setup", Retryable: true, RetryInSeconds: &zero}); err != nil {
					t.Fatal(err)
				}
				if _, err := engine.Tick(context.Background()); err != nil {
					t.Fatal(err)
				}
				var err error
				lease, err = c.Fetch(context.Background(), kiq.FetchRequest{Queues: []string{"default"}})
				if err != nil || lease == nil {
					t.Fatalf("claim: %v %v", lease, err)
				}
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			w.Handle("test", func(ctx context.Context, j *Job) error { cancel(ErrShutdown); return nil })
			w.execute(ctx, lease)
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != kiq.StateDead || job.Attempt != limit || job.LastError == nil || job.LastError.Code != "worker_stopped" {
				t.Fatalf("final claim: %+v %v", job, err)
			}
		})
	}
}

func TestNilHelperReasonsReportOverHTTP(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		state kiq.State
	}{
		{"permanent", Permanent("Not Valid", nil), kiq.StateDead},
		{"retry", Retry("Not Valid", nil), kiq.StateRetrying},
		{"retryAfter", RetryAfter("Not Valid", time.Minute, nil), kiq.StateRetrying},
		{"defer", Defer("Not Valid", time.Minute, nil), kiq.StateDeferred},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, w := outcomeFixture(t, nil)
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			w.Handle("test", func(context.Context, *Job) error { return tc.err })
			w.execute(context.Background(), lease)
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != tc.state {
				t.Fatalf("nil reason: %+v %v", job, err)
			}
			if tc.name == "retryAfter" && job.RunAt.Before(time.Now().Add(59*time.Second)) {
				t.Fatalf("delay lost: %+v", job)
			}
		})
	}
}

func TestSubsecondDelaysScheduleOverHTTP(t *testing.T) {
	for _, tc := range []struct {
		name      string
		result    error
		state     kiq.State
		attempt   int
		deferrals int
	}{
		{"retry", RetryAfter("busy", 200*time.Millisecond, nil), kiq.StateRetrying, 1, 0},
		{"defer", Defer("busy", 200*time.Millisecond, nil), kiq.StateDeferred, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
			c, engine, w := outcomeFixture(t, nil, func() time.Time { return now })
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			w.Handle("test", func(context.Context, *Job) error { return tc.result })
			w.execute(context.Background(), lease)
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil {
				t.Fatal(err)
			}
			if job.State != tc.state || job.Attempt != tc.attempt || job.Deferrals != tc.deferrals || !job.RunAt.Equal(now.Add(time.Second)) {
				t.Fatalf("positive subsecond delay lost: %+v", job)
			}
			now = now.Add(time.Second)
			if _, err := engine.Tick(context.Background()); err != nil {
				t.Fatal(err)
			}
			job, err = c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != kiq.StatePending {
				t.Fatalf("not ready after one second: %+v %v", job, err)
			}
		})
	}
}
