package backendtest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testQueuesStats(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("b", t0.Add(-90*time.Second)))
	enqueue(t, b, newJob("b", t0))
	enqueue(t, b, newJob("a", t0))
	enqueue(t, b, newJob("a", t0.Add(time.Hour)))
	mustClaim(t, b, t0, "a")
	queues, err := b.Queues(ctx, t0)
	if err != nil || len(queues) != 2 {
		t.Fatalf("Queues: %+v %v", queues, err)
	}
	if queues[0].Name != "a" || queues[0].Pending != 0 || queues[0].LatencySeconds != 0 ||
		queues[1].Name != "b" || queues[1].Pending != 2 || queues[1].LatencySeconds != 90 {
		t.Fatalf("Queues: %+v", queues)
	}
	stats, err := b.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[kiq.State]int64{kiq.StatePending: 2, kiq.StateScheduled: 1, kiq.StateActive: 1}
	for _, state := range kiq.States {
		if stats.States[state] != want[state] {
			t.Fatalf("Stats states: %+v", stats.States)
		}
	}
	if stats.Quarantined != 0 {
		t.Fatalf("Stats counts %d undamaged jobs as quarantined", stats.Quarantined)
	}
}

func stats(t *testing.T, b backend.Backend) kiq.Stats {
	t.Helper()
	got, err := b.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The suite never damages storage, so no transition may quarantine.
	if got.Quarantined != 0 {
		t.Fatalf("Stats counts %d undamaged jobs as quarantined", got.Quarantined)
	}
	return got
}

func wantCounters(t *testing.T, b backend.Backend, processed, failed, deferred int64) {
	t.Helper()
	if got := stats(t, b); got.Processed != processed || got.Failed != failed || got.Deferred != deferred {
		t.Fatalf("processed %d, failed %d, deferred %d; want %d, %d, %d",
			got.Processed, got.Failed, got.Deferred, processed, failed, deferred)
	}
}

// testExpiryCounters checks that every expired attempt counts as processed
// and failed exactly once, however many ticks overlap.
func testExpiryCounters(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("pending", t0))
	exhausted := newJob("dead", t0)
	exhausted.MaxAttempts = 1
	enqueue(t, b, exhausted)
	cancelled := enqueue(t, b, newJob("cancelled", t0))
	leases := []kiq.Job{mustClaim(t, b, t0, "pending"), mustClaim(t, b, t0, "dead"), mustClaim(t, b, t0, "cancelled")}
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	deadline := t0.Add(time.Minute)
	var mu sync.Mutex
	expired := 0
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			result, err := b.Tick(ctx, backend.Tick{Now: deadline})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			expired += result.Expired
			mu.Unlock()
		})
	}
	wg.Wait()
	if expired != 3 {
		t.Fatalf("concurrent ticks expired %d leases, want 3", expired)
	}
	wantCounters(t, b, 3, 3, 0)
	if result, err := b.Tick(ctx, backend.Tick{Now: deadline.Add(time.Minute)}); err != nil || result.Expired != 0 {
		t.Fatalf("repeated Tick: %+v %v", result, err)
	}
	for _, lease := range leases {
		for _, op := range leaseOps {
			wantErr(t, op.run(b, ref(lease), deadline.Add(-time.Second)), backend.ErrLeaseLost)
		}
	}
	wantCounters(t, b, 3, 3, 0)
	again := mustClaim(t, b, deadline, "pending")
	if err := b.Complete(ctx, ref(again), deadline); err != nil {
		t.Fatal(err)
	}
	wantCounters(t, b, 4, 3, 0)
}

// testDeferCounters checks that a deferral that hands the claim back counts
// as neither processed nor failed, while one that ends the job counts as both,
// once.
func testDeferCounters(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	defers := func(job kiq.Job, at time.Time, want kiq.State) {
		t.Helper()
		for range 2 {
			if state, err := b.Defer(ctx, ref(job), deferral(job, at, at.Add(time.Minute))); err != nil || state != want {
				t.Fatalf("Defer: %v %v, want %q", state, err, want)
			}
		}
	}
	enqueue(t, b, newJob("refunded", t0))
	defers(mustClaim(t, b, t0, "refunded"), t0, kiq.StateDeferred)
	wantCounters(t, b, 0, 0, 1)

	cancelled := enqueue(t, b, newJob("cancelled", t0))
	lease := mustClaim(t, b, t0, "cancelled")
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	defers(lease, t0, kiq.StateCancelled)
	if got := get(t, b, cancelled.ID); got.Attempt != 1 {
		t.Fatalf("cancelled deferral gave its attempt back: %+v", got)
	}
	wantCounters(t, b, 1, 1, 2)

	budget := newJob("budget", t0)
	budget.MaxDeferrals = 1
	enqueue(t, b, budget)
	defers(mustClaim(t, b, t0, "budget"), t0, kiq.StateDeferred)
	if _, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	later := t0.Add(time.Minute)
	defers(mustClaim(t, b, later, "budget"), later, kiq.StateDead)
	wantCounters(t, b, 2, 2, 4)
}
