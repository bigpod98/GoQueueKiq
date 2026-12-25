package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestCompletionCancellationSettlesPromptly(t *testing.T) {
	for _, mode := range []string{"direct", "lost-complete-rejection", "lost-fail-response", "heartbeat-observes-settlement"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var c *client.Client
			var completes, fails atomic.Int32
			heartbeatLost := make(chan struct{})
			var w *Worker
			c, _, w = outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/complete") {
						n := completes.Add(1)
						// The handler has returned nil and selected completion, but
						// cancellation reaches storage before that report does.
						id := strings.Split(r.URL.Path, "/")[3]
						if _, err := c.Cancel(ctx, id); err != nil {
							t.Error(err)
							rw.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						if mode == "lost-complete-rejection" && n == 1 {
							next.ServeHTTP(httptest.NewRecorder(), r)
							rw.WriteHeader(http.StatusServiceUnavailable)
							return
						}
					}
					if strings.HasSuffix(r.URL.Path, "/fail") {
						n := fails.Add(1)
						if mode == "lost-fail-response" && n == 1 {
							next.ServeHTTP(httptest.NewRecorder(), r)
							rw.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						if mode == "heartbeat-observes-settlement" {
							saved := httptest.NewRecorder()
							next.ServeHTTP(saved, r)
							select {
							case <-heartbeatLost:
							case <-r.Context().Done():
								return
							}
							rw.WriteHeader(saved.Code)
							_, _ = rw.Write(saved.Body.Bytes())
							return
						}
					}
					if mode == "heartbeat-observes-settlement" && strings.HasSuffix(r.URL.Path, "/heartbeat") {
						saved := httptest.NewRecorder()
						next.ServeHTTP(saved, r)
						if saved.Code != http.StatusConflict {
							t.Errorf("heartbeat did not observe settled cancellation: %d", saved.Code)
						}
						rw.WriteHeader(saved.Code)
						_, _ = rw.Write(saved.Body.Bytes())
						close(heartbeatLost)
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			var logs bytes.Buffer
			w.log = slog.New(slog.NewTextHandler(&logs, nil))
			lease := claimOutcome(t, c, kiq.EnqueueRequest{UniqueKey: "settlement"})
			if mode == "heartbeat-observes-settlement" {
				lease.HeartbeatSeconds = 1
			}
			w.Handle("test", func(context.Context, *Job) error { return nil })
			done := make(chan struct{})
			go func() { w.execute(ctx, lease); close(done) }()
			awaitOutcome(t, done) // less than the 15-second lease, without maintenance
			job, err := c.Get(ctx, lease.Job.ID)
			if err != nil || job.State != kiq.StateCancelled || job.LeaseDeadline != nil || job.Attempt != 1 || job.LastError == nil || job.LastError.Code != kiq.FailureCancelled {
				t.Fatalf("cancellation not settled: %+v %v", job, err)
			}
			wantCompletes, wantFails := int32(1), int32(1)
			if mode == "lost-complete-rejection" {
				wantCompletes++
			}
			if mode == "lost-fail-response" {
				wantFails++
			}
			if completes.Load() != wantCompletes || fails.Load() != wantFails {
				t.Fatalf("reports: complete=%d fail=%d", completes.Load(), fails.Load())
			}
			if strings.Contains(logs.String(), "job completed") || strings.Contains(logs.String(), "unconfirmed") || !strings.Contains(logs.String(), "job failed") {
				t.Fatalf("incorrect acknowledgement log: %s", logs.String())
			}
			workers, err := c.Workers(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, worker := range workers {
				if worker.Active != 0 {
					t.Fatalf("activity retained: %+v", worker)
				}
			}
			replacement, err := c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "default", Type: "test", UniqueKey: "settlement"})
			if err != nil || !replacement.Created || replacement.Job.ID == job.ID {
				t.Fatalf("uniqueness retained: %+v %v", replacement, err)
			}
			// A replay after replacement neither counts again nor frees its key.
			if state, err := c.Fail(ctx, job.ID, lease.LeaseID, kiq.FailRequest{Code: kiq.FailureCancelled}); err != nil || state != kiq.StateCancelled {
				t.Fatalf("replayed cancellation: %s %v", state, err)
			}
			if holder, err := c.GetByUniqueKey(ctx, "settlement"); err != nil || holder.ID != replacement.Job.ID {
				t.Fatalf("replacement key: %+v %v", holder, err)
			}
			stats, err := c.Stats(ctx)
			if err != nil || stats.Processed != 1 || stats.Failed != 1 || stats.States[kiq.StateActive] != 0 {
				t.Fatalf("counters: %+v %v", stats, err)
			}
		})
	}
}

func TestCompletionLeaseLostDoesNotReportCancellation(t *testing.T) {
	for _, code := range []string{kiq.CodeLeaseLost, kiq.CodeNotFound} {
		t.Run(code, func(t *testing.T) {
			var fails atomic.Int32
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/complete") {
						status := http.StatusConflict
						if code == kiq.CodeNotFound {
							status = http.StatusNotFound
						}
						rw.WriteHeader(status)
						_ = json.NewEncoder(rw).Encode(kiq.ErrorResponse{Error: code})
						return
					}
					if strings.HasSuffix(r.URL.Path, "/fail") {
						fails.Add(1)
					}
					next.ServeHTTP(rw, r)
				})
			})
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			lease.HeartbeatSeconds = 1
			w.Handle("test", func(context.Context, *Job) error {
				// Even a known cancellation request does not justify reporting
				// after genuine lease loss. Only the distinct rejection does.
				_, err := c.Cancel(context.Background(), lease.Job.ID)
				return err
			})
			w.execute(context.Background(), lease)
			if fails.Load() != 0 {
				t.Fatalf("reported after %s", code)
			}
		})
	}
}

func TestConcurrentLeaseLossStopsCancellationSettlement(t *testing.T) {
	w := &Worker{}
	v := &leaseValidity{deadline: time.Now().Add(time.Minute), cancel: func(error) {}, lostSignal: make(chan struct{})}
	log := slog.New(slog.DiscardHandler)
	err := w.acknowledge(v, log, func(context.Context) error {
		// A heartbeat observes genuine loss while completion's cancellation
		// rejection is in flight. Resolve that evidence before changing reports.
		v.mu.Lock()
		v.loseLocked()
		v.mu.Unlock()
		return &client.Error{Status: http.StatusConflict, Code: kiq.CodeCancellationRequested}
	})
	if err != ErrLeaseLost {
		t.Fatalf("cancellation masked concurrent lease loss: %v", err)
	}
	calls := 0
	err = w.acknowledge(v, log, func(context.Context) error { calls++; return nil })
	if err != ErrLeaseLost || calls != 0 {
		t.Fatalf("settlement sent after lease loss: %v calls=%d", err, calls)
	}
}

func TestCancellationSettlementStillChecksLeaseDeadline(t *testing.T) {
	var offset atomic.Int64
	now := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	var failReports atomic.Int32
	c, engine, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/fail") {
				failReports.Add(1)
				// Expire the lease between the cancellation rejection and the
				// settlement report, before maintenance notices the expiry.
				offset.Add(int64(time.Minute))
			}
			next.ServeHTTP(rw, r)
		})
	}, now)
	ctx := context.Background()
	lease := claimOutcome(t, c, kiq.EnqueueRequest{UniqueKey: "fenced"})
	w.Handle("test", func(context.Context, *Job) error {
		_, err := c.Cancel(ctx, lease.Job.ID)
		return err
	})
	w.execute(ctx, lease)
	job, err := c.Get(ctx, lease.Job.ID)
	if err != nil || job.State != kiq.StateActive || job.LastError != nil || failReports.Load() != 1 {
		t.Fatalf("late settlement escaped fencing: %+v %v reports=%d", job, err, failReports.Load())
	}
	stats, err := c.Stats(ctx)
	if err != nil || stats.Processed != 0 || stats.Failed != 0 {
		t.Fatalf("late report counted: %+v %v", stats, err)
	}
	if _, err := engine.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	job, err = c.Get(ctx, lease.Job.ID)
	if err != nil || job.State != kiq.StateCancelled {
		t.Fatalf("expiry: %+v %v", job, err)
	}
	stats, err = c.Stats(ctx)
	if err != nil || stats.Processed != 1 || stats.Failed != 1 {
		t.Fatalf("expiry counters: %+v %v", stats, err)
	}
}
