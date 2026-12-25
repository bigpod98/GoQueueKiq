package backendtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testFailRetry(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := newJob("q", t0)
	job.UniqueKey = "retry-key"
	enqueue(t, b, job)
	at := t0
	for attempt := 1; attempt <= 3; attempt++ {
		claimed := mustClaim(t, b, at, "q")
		if claimed.Attempt != attempt {
			t.Fatalf("attempt %d, want %d", claimed.Attempt, attempt)
		}
		retryAt := at.Add(time.Minute)
		state := fail(t, b, claimed, at, &retryAt)
		if attempt < 3 {
			if state != kiq.StateRetrying {
				t.Fatalf("attempt %d moved to %q", attempt, state)
			}
			got := wantState(t, b, job.ID, kiq.StateRetrying)
			if !got.RunAt.Equal(retryAt) || got.LastError == nil || got.LastError.Code != "boom" ||
				got.LastError.Attempt != attempt || got.LeaseDeadline != nil {
				t.Fatalf("retrying job: %+v %+v", got, got.LastError)
			}
			if _, ok := claim(t, b, at, nil, "q"); ok {
				t.Fatal("claimed a job waiting for its retry")
			}
			result, err := b.Tick(ctx, backend.Tick{Now: retryAt})
			if err != nil || result.Promoted != 1 {
				t.Fatalf("Tick: %+v %v", result, err)
			}
			at = retryAt
			continue
		}
		if state != kiq.StateDead {
			t.Fatalf("last attempt moved to %q", state)
		}
		again, err := b.Fail(ctx, ref(claimed), backend.Failure{Error: kiq.JobError{Code: "boom"}, RetryAt: &retryAt, Now: at})
		if err != nil || again != kiq.StateDead {
			t.Fatalf("repeated Fail: %v %v", again, err)
		}
	}
	got := wantState(t, b, job.ID, kiq.StateDead)
	if got.FinishedAt == nil {
		t.Fatal("dead job has no finish time")
	}
	if _, err := b.GetByUniqueKey(ctx, "retry-key"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("dead job still holds its unique key: %v", err)
	}
	stats, err := b.Stats(ctx)
	if err != nil || stats.Failed != 3 || stats.Processed != 3 {
		t.Fatalf("Stats: %+v %v", stats, err)
	}
}

func testFailPermanent(t *testing.T, b backend.Backend) {
	enqueue(t, b, newJob("q", t0))
	job := mustClaim(t, b, t0, "q")
	if state := fail(t, b, job, t0, nil); state != kiq.StateDead {
		t.Fatalf("permanent failure moved to %q", state)
	}
	wantState(t, b, job.ID, kiq.StateDead)
}

func deferral(job kiq.Job, at, runAt time.Time) backend.Deferral {
	return backend.Deferral{
		Reason: kiq.Deferral{Code: "attempt_active", Message: "busy", At: at},
		Error:  kiq.JobError{Code: "attempt_active", Message: "deferral budget spent", Attempt: job.Attempt, At: at},
		RunAt:  runAt, Now: at,
	}
}

func testDefer(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := newJob("q", t0)
	job.UniqueKey = "defer-key"
	enqueue(t, b, job)
	at := t0
	for round := 1; round <= 3; round++ {
		claimed := mustClaim(t, b, at, "q")
		if claimed.Attempt != 1 || claimed.Deferrals != round-1 {
			t.Fatalf("round %d claimed attempt %d with %d deferrals", round, claimed.Attempt, claimed.Deferrals)
		}
		runAt := at.Add(time.Minute)
		state, err := b.Defer(ctx, ref(claimed), deferral(claimed, at, runAt))
		if err != nil {
			t.Fatalf("Defer: %v", err)
		}
		if round <= 2 {
			if state != kiq.StateDeferred {
				t.Fatalf("round %d moved to %q", round, state)
			}
			got := wantState(t, b, job.ID, kiq.StateDeferred)
			if got.Attempt != 0 || got.Deferrals != round || !got.RunAt.Equal(runAt) || got.LeaseDeadline != nil ||
				got.LastError != nil || got.LastDeferral == nil || got.LastDeferral.Code != "attempt_active" ||
				got.LastDeferral.Message != "busy" || !got.LastDeferral.At.Equal(at) {
				t.Fatalf("deferred job: %+v %+v", got, got.LastDeferral)
			}
			again, err := b.Defer(ctx, ref(claimed), deferral(claimed, at, runAt))
			if err != nil || again != kiq.StateDeferred {
				t.Fatalf("repeated Defer: %v %v", again, err)
			}
			if got := get(t, b, job.ID); got.Deferrals != round || got.Attempt != 0 {
				t.Fatalf("repeated Defer changed the job: %+v", got)
			}
			_, err = b.Heartbeat(ctx, ref(claimed), at, runAt, nil)
			wantErr(t, err, backend.ErrLeaseLost)
			wantErr(t, b.Complete(ctx, ref(claimed), at), backend.ErrLeaseLost)
			if _, ok := claim(t, b, at, nil, "q"); ok {
				t.Fatal("claimed a deferred job before its run time")
			}
			if held, err := b.GetByUniqueKey(ctx, "defer-key"); err != nil || held.ID != job.ID {
				t.Fatalf("deferred job released its unique key: %v %v", held.ID, err)
			}
			list, err := b.List(ctx, backend.ListQuery{State: kiq.StateDeferred, Limit: 10})
			if err != nil || len(list.Jobs) != 1 || list.Jobs[0].ID != job.ID {
				t.Fatalf("List deferred: %+v %v", list, err)
			}
			result, err := b.Tick(ctx, backend.Tick{Now: runAt})
			if err != nil || result.Promoted != 1 {
				t.Fatalf("Tick: %+v %v", result, err)
			}
			wantState(t, b, job.ID, kiq.StatePending)
			at = runAt
			continue
		}
		if state != kiq.StateDead {
			t.Fatalf("deferral past the budget moved to %q", state)
		}
		got := wantState(t, b, job.ID, kiq.StateDead)
		if got.Attempt != 1 || got.Deferrals != 3 || got.FinishedAt == nil || got.LastError == nil ||
			got.LastError.Code != "attempt_active" || got.LastError.Message != "deferral budget spent" {
			t.Fatalf("dead job: %+v %+v", got, got.LastError)
		}
		if _, err := b.GetByUniqueKey(ctx, "defer-key"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("dead job still holds its unique key: %v", err)
		}
	}
	stats, err := b.Stats(ctx)
	if err != nil || stats.Deferred != 3 || stats.Processed != 1 || stats.Failed != 1 || stats.States[kiq.StateDead] != 1 {
		t.Fatalf("Stats: %+v %v", stats, err)
	}
	later := at.Add(time.Hour)
	retried, err := b.Retry(ctx, job.ID, later)
	if err != nil || retried.State != kiq.StatePending || retried.Attempt != 0 || retried.Deferrals != 0 {
		t.Fatalf("Retry after deferrals: %+v %v", retried, err)
	}
	stale := mustClaim(t, b, later, "q")
	wrong := ref(stale)
	wrong.LeaseID = kiq.NewToken()
	_, err = b.Defer(ctx, wrong, deferral(stale, later, later.Add(time.Minute)))
	wantErr(t, err, backend.ErrLeaseLost)
	wrong = ref(stale)
	wrong.WorkerID = "someone-else"
	_, err = b.Defer(ctx, wrong, deferral(stale, later, later.Add(time.Minute)))
	wantErr(t, err, backend.ErrLeaseLost)
	_, err = b.Defer(ctx, backend.LeaseRef{JobID: "missing", LeaseID: stale.LeaseID}, deferral(stale, later, later))
	wantErr(t, err, backend.ErrNotFound)
	if err := b.Complete(ctx, ref(stale), later); err != nil {
		t.Fatal(err)
	}
	_, err = b.Defer(ctx, ref(stale), deferral(stale, later, later))
	wantErr(t, err, backend.ErrLeaseLost)
}
