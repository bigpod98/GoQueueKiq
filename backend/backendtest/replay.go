package backendtest

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testOperationReplay(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for _, unique := range []string{"", "unique"} {
		input := newJob("replay"+unique, t0)
		input.UniqueKey = unique
		original := enqueue(t, b, input)
		request := backend.Claim{Queues: []string{input.Queue}, LeaseID: kiq.NewToken(),
			WorkerID: "w", Now: t0, Deadline: t0.Add(time.Minute)}
		first, ok, err := b.Claim(ctx, request)
		if err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		other := enqueue(t, b, newJob(input.Queue, t0))
		check := func() {
			t.Helper()
			got, created, err := b.Enqueue(ctx, input)
			if err != nil || !created || !reflect.DeepEqual(got, original) {
				t.Fatalf("enqueue receipt: %+v %v %v", got, created, err)
			}
			got, ok, err = b.Claim(ctx, request)
			if err != nil || !ok || !reflect.DeepEqual(got, first) {
				t.Fatalf("claim receipt: %+v %v %v", got, ok, err)
			}
			if got := get(t, b, other.ID); got.Attempt != 0 || got.State != kiq.StatePending {
				t.Fatalf("replay claimed another job: %+v", got)
			}
		}
		check()
		if got := get(t, b, input.ID); !reflect.DeepEqual(got, first) {
			t.Fatal("enqueue changed active job")
		}
		if err := b.Complete(ctx, ref(first), t0); err != nil {
			t.Fatal(err)
		}
		check()
		if err := b.Delete(ctx, first.ID); err != nil {
			t.Fatal(err)
		}
		check() // receipts survive deletion without resurrecting the job
		if _, err := b.Get(ctx, first.ID); err != backend.ErrNotFound {
			t.Fatalf("resurrection: %v", err)
		}
	}
	// Even a no-work response is a receipt.
	empty := backend.Claim{Queues: []string{"empty"}, LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)}
	if _, ok, err := b.Claim(ctx, empty); ok || err != nil {
		t.Fatal(ok, err)
	}
	waiting := enqueue(t, b, newJob("empty", t0))
	if _, ok, err := b.Claim(ctx, empty); ok || err != nil {
		t.Fatal("empty replay", ok, err)
	}
	if get(t, b, waiting.ID).Attempt != 0 {
		t.Fatal("empty replay consumed attempt")
	}

	// Unique collision receipts do not acquire the key when its holder ends.
	holder := newJob("collision", t0)
	holder.UniqueKey = "collision"
	enqueue(t, b, holder)
	collision := newJob("collision", t0)
	collision.UniqueKey = holder.UniqueKey
	got, created, err := b.Enqueue(ctx, collision)
	if err != nil || created || got.ID != holder.ID {
		t.Fatal("collision", created, err)
	}
	if _, err := b.Cancel(ctx, holder.ID, t0); err != nil {
		t.Fatal(err)
	}
	replacement := newJob("collision", t0)
	replacement.UniqueKey = holder.UniqueKey
	enqueue(t, b, replacement)
	repeated, created, err := b.Enqueue(ctx, collision)
	if err != nil || created || !reflect.DeepEqual(got, repeated) {
		t.Fatal("collision replay", created, err)
	}
	if held, err := b.GetByUniqueKey(ctx, holder.UniqueKey); err != nil || held.ID != replacement.ID {
		t.Fatal("unique ownership changed", err)
	}

	// Cleanup is bounded but the persistent cutoff fences already removed
	// receipts and receipts still waiting for cleanup alike.
	cutoff := t0.Add(time.Millisecond)
	if _, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: cutoff, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Enqueue(ctx, holder); err != backend.ErrOperationExpired {
		t.Fatalf("old enqueue: %v", err)
	}
	if _, _, err := b.Claim(ctx, empty); err != backend.ErrOperationExpired {
		t.Fatalf("old claim: %v", err)
	}
	if _, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: t0.Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Claim(ctx, empty); err != backend.ErrOperationExpired {
		t.Fatalf("cutoff moved backwards: %v", err)
	}
	fresh := newJob("fresh", cutoff)
	fresh.CreatedAt = cutoff
	enqueue(t, b, fresh) // cutoff itself is inclusive
}

// testReceiptBacklog expires receipts recorded out of time order through
// ticks too small for the backlog. Operations before the cutoff are always
// rejected, and every other one keeps returning its original response, even
// though its job is gone.
func testReceiptBacklog(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	type operation struct {
		input, stored kiq.Job
		poll          backend.Claim
	}
	var operations []operation
	for _, offset := range []int{7, 2, 9, 0, 5, 3, 8, 1, 6, 4, 5, 0} {
		at := t0.Add(time.Duration(offset) * time.Second)
		input := newJob("backlog", t0)
		input.CreatedAt = at
		op := operation{input: input, stored: enqueue(t, b, input), poll: backend.Claim{Queues: []string{"nothing"},
			LeaseID: kiq.NewToken(), Now: at, Deadline: at.Add(time.Minute)}}
		if _, ok, err := b.Claim(ctx, op.poll); ok || err != nil {
			t.Fatalf("empty poll: %v %v", ok, err)
		}
		if _, err := b.Cancel(ctx, input.ID, at); err != nil {
			t.Fatal(err)
		}
		if err := b.Delete(ctx, input.ID); err != nil {
			t.Fatal(err)
		}
		operations = append(operations, op)
	}
	enqueue(t, b, newJob("nothing", t0)) // an unfenced, unreplayed poll would claim it
	for _, seconds := range []int{0, 1, 5, 5, 5, 5, 5, 5, 5, 8, 8, 8, 8} {
		cutoff := t0.Add(time.Duration(seconds) * time.Second)
		if _, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: cutoff, Limit: 2}); err != nil {
			t.Fatal(err)
		}
		for _, op := range operations {
			got, created, enqueueErr := b.Enqueue(ctx, op.input)
			_, claimed, claimErr := b.Claim(ctx, op.poll)
			if op.input.CreatedAt.Before(cutoff) {
				wantErr(t, enqueueErr, backend.ErrOperationExpired)
				wantErr(t, claimErr, backend.ErrOperationExpired)
				continue
			}
			if enqueueErr != nil || !created || !reflect.DeepEqual(got, op.stored) {
				t.Fatalf("enqueue at %v with cutoff %v: %+v %v %v", op.input.CreatedAt, cutoff, got, created, enqueueErr)
			}
			if claimErr != nil || claimed {
				t.Fatalf("poll at %v with cutoff %v: %v %v", op.poll.Now, cutoff, claimed, claimErr)
			}
		}
	}
	for _, op := range operations {
		_, err := b.Get(ctx, op.input.ID)
		wantErr(t, err, backend.ErrNotFound)
	}
}

// testReplayTransitions checks that original responses outlive every job
// lifecycle transition without reverting the current job or unique owner.
func testReplayTransitions(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for _, transition := range []string{"expire", "reclaim", "retry", "prune", "defer"} {
		input := newJob(transition, t0)
		input.UniqueKey = transition
		initial := enqueue(t, b, input)
		request := backend.Claim{Queues: []string{transition}, LeaseID: kiq.NewToken(),
			WorkerID: "worker", Now: t0, Deadline: t0.Add(time.Minute)}
		leased, ok, err := b.Claim(ctx, request)
		if err != nil || !ok {
			t.Fatal("initial claim", ok, err)
		}
		switch transition {
		case "expire", "reclaim":
			if _, err := b.Tick(ctx, backend.Tick{Now: request.Deadline}); err != nil {
				t.Fatal(err)
			}
			if transition == "reclaim" {
				mustClaim(t, b, request.Deadline, transition)
			}
		case "retry":
			fail(t, b, leased, t0, nil)
			if _, err := b.Retry(ctx, input.ID, t0); err != nil {
				t.Fatal(err)
			}
		case "prune":
			if err := b.Complete(ctx, ref(leased), t0); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Tick(ctx, backend.Tick{Now: t0, CompletedBefore: t0.Add(time.Millisecond)}); err != nil {
				t.Fatal(err)
			}
			replacement := newJob(transition, t0)
			replacement.UniqueKey = transition
			enqueue(t, b, replacement)
		case "defer":
			if _, err := b.Defer(ctx, ref(leased), deferral(leased, t0, t0)); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Tick(ctx, backend.Tick{Now: t0}); err != nil {
				t.Fatal(err)
			}
		}
		before, beforeErr := b.Get(ctx, input.ID)
		statsBefore, err := b.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ownerBefore, ownerErr := b.GetByUniqueKey(ctx, transition)
		got, created, err := b.Enqueue(ctx, input)
		if err != nil || !created || !reflect.DeepEqual(initial, got) {
			t.Fatal("enqueue snapshot", created, err)
		}
		got, ok, err = b.Claim(ctx, request)
		if err != nil || !ok || !reflect.DeepEqual(leased, got) {
			t.Fatal("claim snapshot", ok, err)
		}
		after, afterErr := b.Get(ctx, input.ID)
		if beforeErr != afterErr || !reflect.DeepEqual(before, after) {
			t.Fatalf("%s changed job: %+v => %+v", transition, before, after)
		}
		statsAfter, err := b.Stats(ctx)
		if err != nil || !reflect.DeepEqual(statsBefore, statsAfter) {
			t.Fatalf("%s changed counters/indexes", transition)
		}
		ownerAfter, afterOwnerErr := b.GetByUniqueKey(ctx, transition)
		if ownerErr != afterOwnerErr || !reflect.DeepEqual(ownerBefore, ownerAfter) {
			t.Fatalf("%s changed unique ownership", transition)
		}
	}
}

// testReportReplay checks that only a repeat of the operation that moved the
// job out of active succeeds, returning the state it produced, until the job
// is claimed again.
func testReportReplay(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := enqueue(t, b, newJob("q", t0))
	first := mustClaim(t, b, t0, "q")
	retryAt := t0.Add(2 * time.Second)
	if state := fail(t, b, first, t0.Add(time.Second), &retryAt); state != kiq.StateRetrying {
		t.Fatalf("Fail moved to %q", state)
	}
	replayFail := func(lease backend.LeaseRef, at time.Time) (kiq.State, error) {
		return b.Fail(ctx, lease, backend.Failure{Error: kiq.JobError{Code: "boom"}, RetryAt: &retryAt, Now: at})
	}
	// A repeat after the lease deadline still succeeds: the report was in time.
	if state, err := replayFail(ref(first), t0.Add(5*time.Minute)); err != nil || state != kiq.StateRetrying {
		t.Fatalf("repeated Fail: %v %v", state, err)
	}
	other := ref(first)
	other.WorkerID = "someone-else"
	_, err := replayFail(other, t0.Add(time.Second))
	wantErr(t, err, backend.ErrLeaseLost)
	for _, op := range leaseOps {
		if op.name != "fail" {
			wantErr(t, op.run(b, ref(first), t0.Add(time.Second)), backend.ErrLeaseLost)
		}
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: retryAt}); err != nil || result.Promoted != 1 {
		t.Fatalf("Tick: %+v %v", result, err)
	}
	wantState(t, b, job.ID, kiq.StatePending)
	if state, err := replayFail(ref(first), retryAt); err != nil || state != kiq.StateRetrying {
		t.Fatalf("Fail repeated after promotion: %v %v", state, err)
	}
	if got := get(t, b, job.ID); got.State != kiq.StatePending || got.Attempt != 1 {
		t.Fatalf("repeated Fail changed the job: %+v", got)
	}
	wantCounters(t, b, 1, 1, 0)

	second := mustClaim(t, b, retryAt, "q")
	_, err = replayFail(ref(first), retryAt)
	wantErr(t, err, backend.ErrLeaseLost)
	runAt := retryAt.Add(time.Minute)
	if state, err := b.Defer(ctx, ref(second), deferral(second, retryAt, runAt)); err != nil || state != kiq.StateDeferred {
		t.Fatalf("Defer: %v %v", state, err)
	}
	for _, op := range leaseOps {
		if op.name != "defer" {
			wantErr(t, op.run(b, ref(second), retryAt), backend.ErrLeaseLost)
		}
	}
	if _, err := b.Tick(ctx, backend.Tick{Now: runAt}); err != nil {
		t.Fatal(err)
	}
	if state, err := b.Defer(ctx, ref(second), deferral(second, retryAt, runAt)); err != nil || state != kiq.StateDeferred {
		t.Fatalf("Defer repeated after promotion: %v %v", state, err)
	}
	if got := get(t, b, job.ID); got.State != kiq.StatePending || got.Deferrals != 1 || got.Attempt != 1 {
		t.Fatalf("repeated Defer changed the job: %+v", got)
	}
	wantCounters(t, b, 1, 1, 1)

	third := mustClaim(t, b, runAt, "q")
	_, err = b.Defer(ctx, ref(second), deferral(second, runAt, runAt))
	wantErr(t, err, backend.ErrLeaseLost)
	if err := b.Complete(ctx, ref(third), runAt); err != nil {
		t.Fatal(err)
	}
	if err := b.Complete(ctx, ref(third), runAt.Add(time.Hour)); err != nil {
		t.Fatalf("repeated Complete: %v", err)
	}
	for _, op := range leaseOps {
		if op.name != "complete" {
			wantErr(t, op.run(b, ref(third), runAt), backend.ErrLeaseLost)
		}
	}
	wantCounters(t, b, 2, 1, 1)
}

// testManualRetryFence checks that a manual retry fences reports made under
// the lease that finished the job.
func testManualRetryFence(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	job := newJob("q", t0)
	job.MaxAttempts = 1
	job.UniqueKey = "manual-fence"
	enqueue(t, b, job)
	claimed := mustClaim(t, b, t0, "q")
	if state := fail(t, b, claimed, t0, nil); state != kiq.StateDead {
		t.Fatalf("Fail moved to %q", state)
	}
	if state := fail(t, b, claimed, t0, nil); state != kiq.StateDead {
		t.Fatalf("repeated Fail moved to %q", state)
	}
	if _, err := b.Retry(ctx, job.ID, t0.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, op := range leaseOps {
		wantErr(t, op.run(b, ref(claimed), t0.Add(time.Second)), backend.ErrLeaseLost)
	}
	if got, err := b.Cancel(ctx, job.ID, t0.Add(2*time.Second)); err != nil || got.State != kiq.StateCancelled {
		t.Fatalf("Cancel: %+v %v", got, err)
	}
	for _, op := range leaseOps {
		wantErr(t, op.run(b, ref(claimed), t0.Add(2*time.Second)), backend.ErrLeaseLost)
	}
	wantState(t, b, job.ID, kiq.StateCancelled)
	wantCounters(t, b, 1, 1, 0)
}
