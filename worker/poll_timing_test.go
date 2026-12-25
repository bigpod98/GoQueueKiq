package worker

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestPollWaitValidation(t *testing.T) {
	c, _, _ := outcomeFixture(t, nil)
	for _, tc := range []struct {
		lease, wait, want int
		invalid           bool
	}{
		{0, 0, 30, false}, {15, 0, 7, false}, {16, 0, 8, false}, {60, 0, 30, false}, {600, 0, 30, false},
		{15, 14, 14, false}, {15, 15, 0, true}, {15, 30, 0, true}, {60, 60, 0, true}, {15, -1, 0, true}, {600, 61, 0, true},
	} {
		w, err := New(Options{Client: c, Queues: []Queue{{Name: "default"}}, LeaseSeconds: tc.lease, WaitSeconds: tc.wait})
		if tc.invalid {
			if err == nil {
				t.Errorf("accepted lease=%d wait=%d", tc.lease, tc.wait)
			}
			continue
		}
		if err != nil || w.options.WaitSeconds != tc.want {
			t.Errorf("lease=%d wait=%d: %+v %v", tc.lease, tc.wait, w, err)
		}
	}
}

func TestShortLeaseDefaultRunsLateArrival(t *testing.T) {
	c, _, _ := outcomeFixture(t, nil)
	w, err := New(Options{Client: c, Queues: []Queue{{Name: "default"}}, LeaseSeconds: 15})
	if err != nil {
		t.Fatal(err)
	}
	// Arrive near the end of the default long poll, leaving conservative budget
	// for execution. This previously inherited a 30-second poll for a 15s lease.
	go func() {
		time.Sleep(time.Duration(w.options.WaitSeconds-1) * time.Second)
		_, err := c.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "default", Type: "test"})
		if err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	var ran atomic.Bool
	w.Handle("test", func(context.Context, *Job) error { ran.Store(true); cancel(); return nil })
	if err := w.Run(ctx); err != nil || !ran.Load() {
		t.Fatalf("late claim: ran=%v err=%v", ran.Load(), err)
	}
}

func TestMalformedRenewalDoesNotExtendValidity(t *testing.T) {
	for _, body := range []string{"null", "{}", `{"deadline":"2099-01-01T00:00:00Z"}`} {
		t.Run(body, func(t *testing.T) {
			t.Parallel()
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/heartbeat") {
						_, _ = rw.Write([]byte(body))
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			lease.LocalDeadline = time.Now().Add(200 * time.Millisecond)
			w.Handle("test", func(ctx context.Context, _ *Job) error {
				<-ctx.Done()
				if context.Cause(ctx) != ErrLeaseLost {
					t.Errorf("cause: %v", context.Cause(ctx))
				}
				return nil
			})
			start := time.Now()
			w.execute(context.Background(), lease)
			if time.Since(start) > time.Second {
				t.Fatal("invalid heartbeat extended validity")
			}
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != kiq.StateActive {
				t.Fatalf("unexpected settlement: %+v %v", job, err)
			}
		})
	}
}

func TestMalformedSettlementNeverConfirms(t *testing.T) {
	for _, op := range []string{"fail", "defer", "complete"} {
		t.Run(op, func(t *testing.T) {
			c, _, w := outcomeFixture(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
					if strings.HasSuffix(r.URL.Path, "/"+op) {
						_, _ = rw.Write([]byte(`{"state":"completed"}`))
						return
					}
					next.ServeHTTP(rw, r)
				})
			})
			var log bytes.Buffer
			w.log = slog.New(slog.NewTextHandler(&log, nil))
			lease := claimOutcome(t, c, kiq.EnqueueRequest{})
			w.Handle("test", func(context.Context, *Job) error {
				if op == "fail" {
					return Permanent("test", nil)
				}
				if op == "defer" {
					return Defer("test", 0, nil)
				}
				return nil
			})
			w.execute(context.Background(), lease)
			if !strings.Contains(log.String(), "acknowledgement unconfirmed") {
				t.Fatalf("outcome confirmed: %s", log.String())
			}
			job, err := c.Get(context.Background(), lease.Job.ID)
			if err != nil || job.State != kiq.StateActive {
				t.Fatalf("unexpected settlement: %+v %v", job, err)
			}
		})
	}
}
