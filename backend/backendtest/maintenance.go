package backendtest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testPrune(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("q", t0))
	completed := mustClaim(t, b, t0, "q")
	if err := b.Complete(ctx, ref(completed), t0); err != nil {
		t.Fatal(err)
	}
	enqueue(t, b, newJob("q", t0))
	dead := mustClaim(t, b, t0, "q")
	fail(t, b, dead, t0, nil)
	cancelled := enqueue(t, b, newJob("q", t0.Add(time.Hour)))
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Hour), CompletedBefore: t0.Add(time.Second), DeadBefore: t0})
	if err != nil || result.Pruned != 2 {
		t.Fatalf("Tick: %+v %v", result, err)
	}
	for _, id := range []string{completed.ID, cancelled.ID} {
		if _, err := b.Get(ctx, id); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("job %s was not pruned: %v", id, err)
		}
	}
	wantState(t, b, dead.ID, kiq.StateDead)
	result, err = b.Tick(ctx, backend.Tick{Now: t0.Add(time.Hour), DeadBefore: t0.Add(time.Second)})
	if err != nil || result.Pruned != 1 {
		t.Fatalf("Tick: %+v %v", result, err)
	}
}

func testPruneRetriedJobs(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for _, terminal := range []kiq.State{kiq.StateDead, kiq.StateCancelled} {
		for _, active := range []bool{false, true} {
			queue := fmt.Sprintf("%s-%t", terminal, active)
			job := enqueue(t, b, newJob(queue, t0))
			if terminal == kiq.StateDead {
				fail(t, b, mustClaim(t, b, t0, queue), t0, nil)
			} else if _, err := b.Cancel(ctx, job.ID, t0); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Retry(ctx, job.ID, t0); err != nil {
				t.Fatal(err)
			}
			state := kiq.StatePending
			if active {
				mustClaim(t, b, t0, queue)
				state = kiq.StateActive
			}
			cutoff := t0.Add(time.Second)
			result, err := b.Tick(ctx, backend.Tick{Now: cutoff, CompletedBefore: cutoff, DeadBefore: cutoff})
			if err != nil || result != (backend.TickResult{}) {
				t.Fatalf("Tick after retrying %s to %s: %+v %v", terminal, state, result, err)
			}
			wantState(t, b, job.ID, state)
			list, err := b.List(ctx, backend.ListQuery{State: state, Queue: queue, Limit: 10})
			if err != nil || len(list.Jobs) != 1 || list.Jobs[0].ID != job.ID {
				t.Fatalf("retried job missing from %s queue index: %+v %v", state, list, err)
			}
		}
	}
}

func testRetry(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := newJob("q", t0)
	job.UniqueKey = "manual"
	enqueue(t, b, job)
	_, err := b.Retry(ctx, job.ID, t0)
	wantErr(t, err, backend.ErrNotRetryable)
	claimed := mustClaim(t, b, t0, "q")
	fail(t, b, claimed, t0, nil)
	later := t0.Add(time.Hour)
	got, err := b.Retry(ctx, job.ID, later)
	if err != nil || got.State != kiq.StatePending || got.Attempt != 0 || !got.RunAt.Equal(later) || got.FinishedAt != nil {
		t.Fatalf("Retry: %+v %v", got, err)
	}
	if held, err := b.GetByUniqueKey(ctx, "manual"); err != nil || held.ID != job.ID {
		t.Fatalf("retried job does not hold its key: %v %v", held.ID, err)
	}
	claimed = mustClaim(t, b, later, "q")
	if claimed.ID != job.ID || claimed.Attempt != 1 {
		t.Fatalf("claimed %+v", claimed)
	}
	fail(t, b, claimed, later, nil)
	replacement := newJob("q", later)
	replacement.UniqueKey = "manual"
	enqueue(t, b, replacement)
	_, err = b.Retry(ctx, job.ID, later)
	wantErr(t, err, backend.ErrUniqueConflict)
	wantState(t, b, job.ID, kiq.StateDead)
	_, err = b.Retry(ctx, "missing", later)
	wantErr(t, err, backend.ErrNotFound)
}

func testDelete(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := enqueue(t, b, newJob("q", t0))
	wantErr(t, b.Delete(ctx, job.ID), backend.ErrNotTerminal)
	if _, err := b.Cancel(ctx, job.ID, t0); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	_, err := b.Get(ctx, job.ID)
	wantErr(t, err, backend.ErrNotFound)
	wantErr(t, b.Delete(ctx, job.ID), backend.ErrNotFound)
	list, err := b.List(ctx, backend.ListQuery{State: kiq.StateCancelled, Limit: 10})
	if err != nil || len(list.Jobs) != 0 {
		t.Fatalf("deleted job still listed: %+v %v", list, err)
	}
}
