package server_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// fakeClock is a settable engine clock.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Set(now time.Time) {
	c.mu.Lock()
	c.now = now
	c.mu.Unlock()
}

// TestEngineLeaseDeadline checks that the engine passes its clock to every
// lease operation, so a lease is lost at its deadline even before a
// maintenance tick has run.
func TestEngineLeaseDeadline(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	operations := map[string]func(*server.Engine, backend.LeaseRef) error{
		"heartbeat": func(e *server.Engine, lease backend.LeaseRef) error {
			_, err := e.Heartbeat(ctx, lease, kiq.HeartbeatRequest{LeaseSeconds: 60})
			return err
		},
		"complete": func(e *server.Engine, lease backend.LeaseRef) error { return e.Complete(ctx, lease) },
		"fail": func(e *server.Engine, lease backend.LeaseRef) error {
			_, err := e.Fail(ctx, lease, kiq.FailRequest{Code: "boom", Retryable: true})
			return err
		},
		"defer": func(e *server.Engine, lease backend.LeaseRef) error {
			_, err := e.Defer(ctx, lease, kiq.DeferRequest{Code: "busy"})
			return err
		},
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			clock := &fakeClock{now: start}
			engine := server.NewEngine(server.Config{Backend: memory.New(), Now: clock.Now})
			if _, err := engine.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
				t.Fatal(err)
			}
			lease, err := engine.Fetch(ctx, "w", kiq.FetchRequest{Queues: []string{"q"}, LeaseSeconds: kiq.MinLeaseSeconds})
			if err != nil || lease == nil {
				t.Fatalf("Fetch: %+v %v", lease, err)
			}
			ref := backend.LeaseRef{JobID: lease.Job.ID, LeaseID: lease.LeaseID, WorkerID: "w"}
			clock.Set(lease.Deadline)
			if err := operation(engine, ref); !errors.Is(err, backend.ErrLeaseLost) {
				t.Fatalf("%s at the deadline: %v, want lease lost", name, err)
			}
			job, err := engine.Get(ctx, lease.Job.ID)
			if err != nil || job.State != kiq.StateActive || !job.LeaseDeadline.Equal(lease.Deadline) {
				t.Fatalf("rejected %s changed the job: %+v %v", name, job, err)
			}
			if result, err := engine.Tick(ctx); err != nil || result.Expired != 1 {
				t.Fatalf("Tick: %+v %v", result, err)
			}
		})
	}
}

func TestLongPollWakesOnEnqueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := server.NewEngine(server.Config{Backend: memory.New()})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var lease *kiq.Lease
		var fetchErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			lease, fetchErr = engine.Fetch(ctx, "worker", kiq.FetchRequest{Queues: []string{"wake"}, WaitSeconds: 10})
		}()

		// Let Fetch finish its empty claim and block on the wakeup or poll timer.
		synctest.Wait()
		select {
		case <-done:
			t.Fatalf("fetch returned before enqueue: lease %v, error %v", lease, fetchErr)
		default:
		}
		enqueued, err := engine.Enqueue(ctx, kiq.EnqueueRequest{Queue: "wake", Type: "t"})
		if err != nil {
			t.Fatal(err)
		}

		// Wait lets runnable goroutines finish without advancing fake time.
		// Fetch must therefore return on the enqueue signal alone.
		synctest.Wait()
		select {
		case <-done:
			if fetchErr != nil || lease == nil || lease.Job.ID != enqueued.Job.ID {
				t.Fatalf("fetch after enqueue: lease %v, error %v; want job %s", lease, fetchErr, enqueued.Job.ID)
			}
		default:
			t.Fatal("enqueue did not wake the waiting fetch")
		}
	})
}
