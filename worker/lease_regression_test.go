package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestFetchBudgetIncludesLongPollAndResponseDelay(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			t.Parallel()
			var sent, received time.Time
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				sent = time.Now()
				// Represents both time waiting for a job and delivery of its response.
				time.Sleep(80 * time.Millisecond)
				_ = json.NewEncoder(rw).Encode(kiq.Lease{Job: kiq.Job{ID: strings.Repeat("a", 32), Queue: "q", Type: "t", State: kiq.StateActive}, LeaseID: strings.Repeat("b", 64), HeartbeatSeconds: 3, Deadline: time.Now().Add(skew + 15*time.Second)})
			}))
			defer srv.Close()
			c, err := client.New(srv.URL, strings.Repeat("x", 32), client.Options{AllowHTTP: true})
			if err != nil {
				t.Fatal(err)
			}
			before := time.Now()
			lease, err := c.Fetch(context.Background(), kiq.FetchRequest{LeaseSeconds: 15, WaitSeconds: 30})
			received = time.Now()
			if err != nil {
				t.Fatal(err)
			}
			if lease.LocalDeadline.After(sent.Add(15*time.Second)) || lease.LocalDeadline.Before(before.Add(15*time.Second-2*time.Millisecond)) {
				t.Fatalf("budget does not start at send: %v", lease.LocalDeadline)
			}
			if lease.LocalDeadline.After(received.Add(15*time.Second - 50*time.Millisecond)) {
				t.Fatal("response latency was refunded")
			}
		})
	}
}

func TestFirstHeartbeatUsesRemainingFetchBudget(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			t.Parallel()
			renewed := make(chan time.Time, 1)
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/heartbeat") {
						sent := time.Now()
						next.ServeHTTP(rw, r)
						select {
						case renewed <- sent:
						default:
						}
						return
					}
					next.ServeHTTP(rw, r)
				})
			}, func() time.Time { return time.Now().Add(skew) })
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			// Model a late long-poll response: the conservative local budget is
			// shorter than the advertised three-second heartbeat interval.
			deadline := time.Now().Add(500 * time.Millisecond)
			lease.LocalDeadline = deadline
			w.Handle("test", func(ctx context.Context, _ *Job) error {
				// No Progress call: renewal must be scheduled by the worker.
				select {
				case sent := <-renewed:
					if !sent.Before(deadline) {
						t.Errorf("first heartbeat sent after initial validity: %v", sent)
					}
				case <-ctx.Done():
					t.Errorf("lost lease before first renewal: %v", context.Cause(ctx))
					return ctx.Err()
				}
				// The renewal must extend validity beyond the original budget.
				timer := time.NewTimer(time.Until(deadline.Add(100 * time.Millisecond)))
				defer timer.Stop()
				select {
				case <-timer.C:
					return nil
				case <-ctx.Done():
					t.Errorf("renewal did not extend validity: %v", context.Cause(ctx))
					return ctx.Err()
				}
			})
			w.execute(context.Background(), lease)
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != kiq.StateCompleted {
				t.Fatalf("outcome: %+v %v", job, err)
			}
		})
	}
}

func TestInitialOutageExpiryIgnoresServerClock(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			t.Parallel()
			var reports, beats atomic.Int32
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/heartbeat") {
						beats.Add(1)
						rw.WriteHeader(503)
						return
					}
					if strings.HasSuffix(r.URL.Path, "/complete") {
						reports.Add(1)
					}
					next.ServeHTTP(rw, r)
				})
			}, func() time.Time { return time.Now().Add(skew) })
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			lease.LocalDeadline = time.Now().Add(150 * time.Millisecond)
			w.Handle("test", func(ctx context.Context, _ *Job) error {
				<-ctx.Done()
				if context.Cause(ctx) != ErrLeaseLost {
					t.Errorf("cause: %v", context.Cause(ctx))
				}
				return nil
			})
			started := time.Now()
			w.execute(context.Background(), lease)
			if time.Since(started) > time.Second || reports.Load() != 0 || beats.Load() != 1 {
				t.Fatalf("expiry: duration=%v reports=%d beats=%d", time.Since(started), reports.Load(), beats.Load())
			}
		})
	}
}

func TestExpiredFetchBudgetDoesNotStartHandler(t *testing.T) {
	c, _, w := outcomeFixture(t, nil)
	lease := claimOutcome(t, c, kiq.EnqueueRequest{})
	lease.LocalDeadline = time.Now().Add(-time.Millisecond)
	w.Handle("test", func(context.Context, *Job) error { t.Fatal("started without proven validity"); return nil })
	w.execute(context.Background(), lease)
}

func TestInvalidProgressDoesNotPoisonRenewal(t *testing.T) {
	beats := make(chan kiq.HeartbeatRequest, 4)
	c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/heartbeat") {
				var b bytes.Buffer
				if _, err := b.ReadFrom(r.Body); err != nil {
					t.Error(err)
				}
				var request kiq.HeartbeatRequest
				if err := json.Unmarshal(b.Bytes(), &request); err != nil {
					t.Error(err)
				}
				r.Body = io.NopCloser(bytes.NewReader(b.Bytes()))
				next.ServeHTTP(rw, r)
				beats <- request
				return
			}
			next.ServeHTTP(rw, r)
		})
	})
	lease := claimOutcome(t, c, kiq.EnqueueRequest{})
	lease.HeartbeatSeconds = 1
	w.Handle("test", func(ctx context.Context, j *Job) error {
		j.Progress(.25, "valid")
		j.Progress(math.NaN(), "invalid")
		select {
		case beat := <-beats:
			if beat.Progress == nil || *beat.Progress != .25 || beat.Message != "valid" {
				t.Errorf("lost valid progress: %+v", beat)
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		j.Progress(.75, "recovered")
		select {
		case beat := <-beats:
			if beat.Progress == nil || *beat.Progress != .75 {
				t.Errorf("no recovery: %+v", beat)
			}
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		return nil
	})
	w.execute(context.Background(), lease)
	job, err := c.Get(context.Background(), lease.Job.ID)
	if err != nil || job.State != kiq.StateCompleted {
		t.Fatalf("outcome: %+v %v", job, err)
	}
}

func TestOutcomeRetriesKeepRenewing(t *testing.T) {
	for _, outcome := range []string{"complete", "fail", "defer"} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			var reports, beats atomic.Int32
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/heartbeat") {
						beats.Add(1)
					}
					if strings.HasSuffix(r.URL.Path, "/"+outcome) && reports.Add(1) <= 2 {
						rw.WriteHeader(503)
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			lease.HeartbeatSeconds = 1
			// Without renewal this known budget runs out before the third report.
			lease.LocalDeadline = time.Now().Add(1500 * time.Millisecond)
			w.Handle("test", func(context.Context, *Job) error {
				switch outcome {
				case "fail":
					return Permanent("test", nil)
				case "defer":
					return Defer("busy", time.Minute, nil)
				}
				return nil
			})
			w.execute(context.Background(), lease)
			if reports.Load() != 3 || beats.Load() < 2 {
				t.Fatalf("reports=%d beats=%d", reports.Load(), beats.Load())
			}
			job, err := c.Get(context.Background(), lease.Job.ID)
			expected := map[string]kiq.State{"complete": kiq.StateCompleted, "fail": kiq.StateDead, "defer": kiq.StateDeferred}[outcome]
			if err != nil || job.State != expected {
				t.Fatalf("outcome: %+v %v", job, err)
			}
		})
	}
}

func TestConfirmedReportWinsConcurrentHeartbeatLoss(t *testing.T) {
	heartbeatLost := make(chan struct{})
	var log bytes.Buffer
	c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/complete") {
				saved := httptest.NewRecorder()
				next.ServeHTTP(saved, r) // commit; hold the acknowledgement until a heartbeat observes it
				<-heartbeatLost
				rw.WriteHeader(saved.Code)
				return
			}
			next.ServeHTTP(rw, r)
			if strings.HasSuffix(r.URL.Path, "/heartbeat") {
				close(heartbeatLost)
			}
		})
	})
	w.log = slog.New(slog.NewTextHandler(&log, nil))
	lease := claimOutcome(t, c, kiq.EnqueueRequest{})
	lease.HeartbeatSeconds = 1
	w.Handle("test", func(context.Context, *Job) error { return nil })
	w.execute(context.Background(), lease)
	if !strings.Contains(log.String(), "job completed") || strings.Contains(log.String(), "unconfirmed") {
		t.Fatalf("confirmed result undone: %s", log.String())
	}
}

func TestHeartbeatLossStopsOutcomeRetries(t *testing.T) {
	var reports atomic.Int32
	var log bytes.Buffer
	c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/complete") {
				reports.Add(1)
				time.Sleep(1200 * time.Millisecond)
				rw.WriteHeader(503)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/heartbeat") {
				rw.WriteHeader(409)
				_ = json.NewEncoder(rw).Encode(kiq.ErrorResponse{Error: kiq.CodeLeaseLost})
				return
			}
			next.ServeHTTP(rw, r)
		})
	})
	w.log = slog.New(slog.NewTextHandler(&log, nil))
	lease := claimOutcome(t, c, kiq.EnqueueRequest{})
	lease.HeartbeatSeconds = 1
	w.Handle("test", func(context.Context, *Job) error { return nil })
	w.execute(context.Background(), lease)
	if reports.Load() != 1 || strings.Contains(log.String(), "job completed") {
		t.Fatalf("reports=%d log=%s", reports.Load(), log.String())
	}
}

func TestAcknowledgementBoundsRPCByKnownValidity(t *testing.T) {
	w := &Worker{}
	v := &leaseValidity{deadline: time.Now().Add(30 * time.Millisecond), cancel: func(error) {}, lostSignal: make(chan struct{})}
	calls := 0
	err := w.acknowledge(v, slog.New(slog.DiscardHandler), func(ctx context.Context) error {
		calls++
		deadline, has := ctx.Deadline()
		if !has || deadline.After(v.deadline) {
			t.Errorf("RPC exceeds validity")
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if err == nil || calls != 1 {
		t.Fatalf("acknowledged expired RPC: %v calls=%d", err, calls)
	}
}

func TestStaleHeartbeatPreservesBudgetAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		state kiq.State
	}{
		{"expiry", ErrLeaseLost, kiq.StateActive},
		{"cancel", ErrCancelled, kiq.StateCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				now := time.Now()
				c, w := timedOutcomeFixture(t, nil, func() time.Time { return now })
				lease := claimOutcome(t, c, kiq.EnqueueRequest{})
				now = now.Add(5 * time.Second)
				request := kiq.HeartbeatRequest{LeaseSeconds: 30}
				applied, err := c.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, request)
				if err != nil || applied.Stale || !applied.Deadline.Equal(now.Add(30*time.Second)) {
					t.Fatalf("first renewal: %+v %v", applied, err)
				}
				// Subsequent requests reach a replica with an older timestamp.
				now = now.Add(-time.Second)
				request.LeaseSeconds = 60
				stale, err := c.Heartbeat(ctx, lease.Job.ID, lease.LeaseID, request)
				if err != nil || !stale.Stale || !stale.Deadline.Equal(applied.Deadline) {
					t.Fatalf("stale renewal: %+v %v", stale, err)
				}
				if tc.cause == ErrCancelled {
					if _, err := c.Cancel(ctx, lease.Job.ID); err != nil {
						t.Fatal(err)
					}
				}
				lease.LocalDeadline = time.Now().Add(time.Second)
				w.Handle("test", func(ctx context.Context, job *Job) error {
					job.Progress(.25, "late")
					select {
					case <-ctx.Done():
						if context.Cause(ctx) != tc.cause || time.Now().After(lease.LocalDeadline) {
							t.Errorf("cause %v at %v, want %v by %v", context.Cause(ctx), time.Now(), tc.cause, lease.LocalDeadline)
						}
					case <-time.After(2 * time.Second):
						t.Error("stale heartbeat extended local validity")
					}
					return nil
				})
				w.execute(ctx, lease)
				job, err := c.Get(ctx, lease.Job.ID)
				if err != nil || job.State != tc.state || job.Progress != nil {
					t.Fatalf("after stale heartbeat: %+v %v", job, err)
				}
			})
		})
	}
}

func TestHandlerResultDuringHeartbeatSettlement(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result error
		state  kiq.State
		code   string
	}{
		{"success", nil, kiq.StateCompleted, ""},
		{"failure", Permanent("bad_input", nil), kiq.StateDead, "bad_input"},
		{"deferral", Defer("busy", time.Minute, nil), kiq.StateDeferred, ""},
		{"at_deadline", nil, kiq.StateDead, "timeout"},
		{"timeout", nil, kiq.StateDead, "timeout"},
		{"cancelled", nil, kiq.StateCancelled, kiq.FailureCancelled},
		{"shutdown", nil, kiq.StateDead, "worker_stopped"},
		{"lease_lost", nil, kiq.StateActive, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := make(chan struct{})
				signalStart := sync.OnceFunc(func() { close(started) })
				parent, stop := context.WithCancelCause(context.Background())
				defer stop(nil)
				reports := 0
				c, w := timedOutcomeFixture(t, func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
						if strings.HasSuffix(r.URL.Path, "/heartbeat") {
							signalStart()
							// Cross the execution deadline inside the 1.5s heartbeat RPC budget.
							time.Sleep(1250 * time.Millisecond)
							if tc.name == "shutdown" {
								stop(ErrShutdown)
							}
							if tc.name == "lease_lost" {
								rw.WriteHeader(http.StatusConflict)
								_ = json.NewEncoder(rw).Encode(kiq.ErrorResponse{Error: kiq.CodeLeaseLost})
								return
							}
						} else if strings.Contains(r.URL.Path, "/leases/") {
							reports++
						}
						next.ServeHTTP(rw, r)
					})
				})
				lease := claimOutcome(t, c, kiq.EnqueueRequest{TimeoutSeconds: 1, MaxAttempts: 1})
				w.Handle("test", func(ctx context.Context, job *Job) error {
					job.Progress(.5, "running")
					<-started
					switch tc.name {
					case "at_deadline":
						// Returning exactly at the deadline can race timer delivery.
						time.Sleep(time.Second)
					case "timeout":
						<-ctx.Done()
					case "cancelled":
						if _, err := c.Cancel(ctx, job.ID); err != nil {
							t.Fatal(err)
						}
					}
					return tc.result
				})
				w.execute(parent, lease)
				job, err := c.Get(context.Background(), lease.Job.ID)
				wantReports := 1
				if tc.name == "lease_lost" {
					wantReports = 0
				}
				if err != nil || reports != wantReports || job.State != tc.state ||
					(tc.code != "" && (job.LastError == nil || job.LastError.Code != tc.code)) {
					t.Fatalf("result: %+v error=%+v reports=%d err=%v", job, job.LastError, reports, err)
				}
			})
		})
	}
}

func TestTwoMissedHeartbeatsRecoverBeforeStrictExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var beats int
		renewed := make(chan struct{})
		c, w := timedOutcomeFixture(t, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/heartbeat") {
					beats++
					if beats <= 2 {
						rw.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					next.ServeHTTP(rw, r)
					if beats == 3 {
						close(renewed)
					}
					return
				}
				if strings.HasSuffix(r.URL.Path, "/complete") {
					// Keep settlement open past the initial budget and the
					// fourth heartbeat, while the renewed lease is live.
					time.Sleep(1250 * time.Millisecond)
				}
				next.ServeHTTP(rw, r)
			})
		})
		lease := claimOutcome(t, c, kiq.EnqueueRequest{})
		lease.HeartbeatSeconds = 1
		lease.LocalDeadline = time.Now().Add(3750 * time.Millisecond)
		w.Handle("test", func(ctx context.Context, _ *Job) error {
			select {
			case <-renewed:
				if !time.Now().Before(lease.LocalDeadline) {
					t.Error("third heartbeat missed the initial deadline")
				}
				return nil
			case <-ctx.Done():
				t.Errorf("lost before recovery: %v", context.Cause(ctx))
				return ctx.Err()
			}
		})
		w.execute(context.Background(), lease)
		job, err := c.Get(context.Background(), lease.Job.ID)
		if err != nil || job.State != kiq.StateCompleted || beats < 4 {
			t.Fatalf("recovery: %+v %v beats=%d", job, err, beats)
		}
	})
}

// Simulate a committed report whose response was lost. The retry must confirm
// the same transition, rather than rerunning a handler or counting it twice.
func TestLostOutcomeResponseRetriesSameReport(t *testing.T) {
	for _, outcome := range []string{"complete", "fail", "defer"} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			var reports atomic.Int32
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/"+outcome) && reports.Add(1) == 1 {
						saved := httptest.NewRecorder()
						next.ServeHTTP(saved, r)
						rw.WriteHeader(503) // replace committed response with a temporary error
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			w.Handle("test", func(context.Context, *Job) error {
				switch outcome {
				case "fail":
					return Permanent("test", nil)
				case "defer":
					return Defer("busy", time.Minute, nil)
				}
				return nil
			})
			w.execute(context.Background(), lease)
			stats, err := c.Stats(context.Background())
			if err != nil || reports.Load() != 2 {
				t.Fatalf("replay reports=%d err=%v", reports.Load(), err)
			}
			if outcome == "defer" {
				if stats.Deferred != 1 || stats.Processed != 0 {
					t.Fatalf("replayed deferral counted twice: %+v", stats)
				}
			} else if stats.Processed != 1 {
				t.Fatalf("replayed result counted twice: %+v", stats)
			}
		})
	}
}

func TestTimedOutOutcomeAttemptUsesRenewedBudgetForRetry(t *testing.T) {
	var reports, beats atomic.Int32
	c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/heartbeat") {
				beats.Add(1)
			}
			if strings.HasSuffix(r.URL.Path, "/complete") && reports.Add(1) == 1 {
				_, _ = io.Copy(io.Discard, r.Body)
				<-r.Context().Done()
				return
			}
			next.ServeHTTP(rw, r)
		})
	})
	lease := claimOutcome(t, c, kiq.EnqueueRequest{})
	lease.LocalDeadline = time.Now().Add(1500 * time.Millisecond)
	lease.HeartbeatSeconds = 1
	w.Handle("test", func(context.Context, *Job) error { return nil })
	w.execute(context.Background(), lease)
	job, err := c.Get(context.Background(), lease.Job.ID)
	if err != nil || job.State != kiq.StateCompleted || reports.Load() != 2 || beats.Load() < 2 {
		t.Fatalf("timeout retry: %+v %v reports=%d beats=%d", job, err, reports.Load(), beats.Load())
	}
}
