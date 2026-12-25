package backendtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testHeartbeat(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("q", t0))
	job := mustClaim(t, b, t0, "q")
	deadline := t0.Add(5 * time.Minute)
	progress := &kiq.Progress{Fraction: 0.5, Message: "half", UpdatedAt: t0.Add(time.Second)}
	beat, err := b.Heartbeat(ctx, ref(job), t0, deadline, progress)
	if err != nil || beat.Cancel || beat.Stale || !beat.Deadline.Equal(deadline) {
		t.Fatalf("Heartbeat: %+v %v", beat, err)
	}
	got := get(t, b, job.ID)
	if !got.LeaseDeadline.Equal(deadline) || got.Progress == nil || got.Progress.Fraction != 0.5 ||
		got.Progress.Message != "half" || !got.Progress.UpdatedAt.Equal(progress.UpdatedAt) {
		t.Fatalf("after heartbeat: %+v %+v", got, got.Progress)
	}
	if _, err := b.Heartbeat(ctx, ref(job), t0.Add(time.Second), deadline, nil); err != nil {
		t.Fatal(err)
	}
	if got := get(t, b, job.ID); got.Progress == nil || got.Progress.Fraction != 0.5 {
		t.Fatal("a heartbeat without progress cleared it")
	}
	wrong := ref(job)
	wrong.LeaseID = kiq.NewToken()
	_, err = b.Heartbeat(ctx, wrong, t0, deadline, nil)
	wantErr(t, err, backend.ErrLeaseLost)
	wrong = ref(job)
	wrong.WorkerID = "someone-else"
	_, err = b.Heartbeat(ctx, wrong, t0, deadline, nil)
	wantErr(t, err, backend.ErrLeaseLost)
	_, err = b.Heartbeat(ctx, backend.LeaseRef{JobID: "missing", LeaseID: job.LeaseID}, t0, deadline, nil)
	wantErr(t, err, backend.ErrNotFound)
}

func testReorderedHeartbeats(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	at := func(seconds int) time.Time { return t0.Add(time.Duration(seconds) * time.Second) }
	enqueue(t, b, newJob("q", t0))
	job := mustClaim(t, b, t0, "q")
	enqueue(t, b, newJob("q", t0))
	other := mustClaim(t, b, at(20), "q") // deadline at 80, between the two proposals

	progress := &kiq.Progress{Fraction: .75, Message: "new", UpdatedAt: at(30)}
	old := &kiq.Progress{Fraction: .25, Message: "old", UpdatedAt: at(15)}
	check := func(now, proposed, effective int, update *kiq.Progress, stale, cancel bool) {
		t.Helper()
		beat, err := b.Heartbeat(ctx, ref(job), at(now), at(proposed), update)
		if err != nil || beat.Stale != stale || beat.Cancel != cancel || !beat.Deadline.Equal(at(effective)) {
			t.Fatalf("heartbeat at %d: %+v %v, want deadline %d stale=%v cancel=%v", now, beat, err, effective, stale, cancel)
		}
		got := wantState(t, b, job.ID, kiq.StateActive)
		if got.LeaseDeadline == nil || !got.LeaseDeadline.Equal(beat.Deadline) || got.CancelRequested != beat.Cancel ||
			got.Progress == nil || *got.Progress != *progress {
			t.Fatalf("stored after heartbeat at %d: %+v progress=%+v", now, got, got.Progress)
		}
	}
	check(30, 90, 90, progress, false, false)
	check(15, 75, 90, old, true, false)
	for _, queue := range []string{"", "q"} {
		wantIDs(t, "active after stale renewal", listAll(t, b, kiq.StateActive, queue, 1), []string{other.ID, job.ID})
	}
	// Ties cannot overwrite the first writer. A renewal without progress
	// must still advance the ordering boundary for delayed progress updates.
	check(30, 45, 90, old, true, false)
	check(35, 95, 95, nil, false, false)
	check(32, 75, 95, old, true, false)
	if result, err := b.Tick(ctx, backend.Tick{Now: at(76)}); err != nil || result.Expired != 0 {
		t.Fatalf("expired at stale deadline: %+v %v", result, err)
	}
	if err := b.Complete(ctx, ref(other), at(76)); err != nil {
		t.Fatal(err)
	}
	// A newer request can shorten the lease. A superseded longer request
	// cannot undo that decision and must still see current cancellation.
	check(77, 92, 92, nil, false, false)
	if _, err := b.Cancel(ctx, job.ID, at(78)); err != nil {
		t.Fatal(err)
	}
	check(76, 136, 92, old, true, true)
	if result, err := b.Tick(ctx, backend.Tick{Now: at(92)}); err != nil || result.Expired != 1 {
		t.Fatalf("shortened deadline: %+v %v", result, err)
	}
	wantState(t, b, job.ID, kiq.StateCancelled)
	_, err := b.Heartbeat(ctx, ref(job), at(15), at(75), old)
	wantErr(t, err, backend.ErrLeaseLost)
}

func testHeartbeatNewLease(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	at := time.Time{} // valid engine time, even as the last renewal
	enqueue(t, b, newJob("q", at))
	for attempt := 1; attempt <= 2; attempt++ {
		job := mustClaim(t, b, at, "q")
		beat, err := b.Heartbeat(ctx, ref(job), at.Add(-time.Millisecond), at.Add(time.Hour), nil)
		if err != nil || !beat.Stale || !beat.Deadline.Equal(*job.LeaseDeadline) {
			t.Fatalf("pre-claim heartbeat: %+v %v", beat, err)
		}
		beat, err = b.Heartbeat(ctx, ref(job), at, at.Add(time.Hour), nil)
		if err != nil || beat.Stale || !beat.Deadline.Equal(at.Add(time.Hour)) {
			t.Fatalf("first renewal of attempt %d: %+v %v", attempt, beat, err)
		}
		if attempt == 1 {
			fail(t, b, job, at, &at)
			if result, err := b.Tick(ctx, backend.Tick{Now: at}); err != nil || result.Promoted != 1 {
				t.Fatalf("retry: %+v %v", result, err)
			}
		}
	}
}

func testComplete(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	enqueue(t, b, newJob("q", t0))
	job := mustClaim(t, b, t0, "q")
	done := t0.Add(time.Second)
	if err := b.Complete(ctx, ref(job), done); err != nil {
		t.Fatal(err)
	}
	if err := b.Complete(ctx, ref(job), done.Add(time.Second)); err != nil {
		t.Fatalf("repeated Complete: %v", err)
	}
	got := wantState(t, b, job.ID, kiq.StateCompleted)
	if got.FinishedAt == nil || !got.FinishedAt.Equal(done) || got.LeaseDeadline != nil {
		t.Fatalf("completed job: %+v", got)
	}
	_, err := b.Heartbeat(ctx, ref(job), done, t0.Add(time.Hour), nil)
	wantErr(t, err, backend.ErrLeaseLost)
	_, err = b.Fail(ctx, ref(job), backend.Failure{Error: kiq.JobError{Code: "x"}, Now: done})
	wantErr(t, err, backend.ErrLeaseLost)
	stats, err := b.Stats(ctx)
	if err != nil || stats.Processed != 1 || stats.Failed != 0 || stats.States[kiq.StateCompleted] != 1 {
		t.Fatalf("Stats: %+v %v", stats, err)
	}
}

func testExpireLeases(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	retried := enqueue(t, b, newJob("a", t0))
	exhausted := newJob("b", t0)
	exhausted.MaxAttempts = 1
	enqueue(t, b, exhausted)
	cancelled := enqueue(t, b, newJob("c", t0))
	enqueue(t, b, newJob("d", t0))
	first := mustClaim(t, b, t0, "a")
	mustClaim(t, b, t0, "b")
	mustClaim(t, b, t0, "c")
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	extended := mustClaim(t, b, t0, "d")
	if _, err := b.Heartbeat(ctx, ref(extended), t0, t0.Add(time.Hour), nil); err != nil {
		t.Fatal(err)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(30 * time.Second)}); err != nil || result.Expired != 0 {
		t.Fatalf("Tick before deadlines: %+v %v", result, err)
	}
	later := t0.Add(2 * time.Minute)
	result, err := b.Tick(ctx, backend.Tick{Now: later})
	if err != nil || result.Expired != 3 {
		t.Fatalf("Tick: %+v %v", result, err)
	}
	got := wantState(t, b, retried.ID, kiq.StatePending)
	if got.LastError == nil || got.LastError.Code != kiq.FailureLeaseExpired || !got.RunAt.Equal(later) {
		t.Fatalf("expired job: %+v %+v", got, got.LastError)
	}
	wantState(t, b, exhausted.ID, kiq.StateDead)
	wantState(t, b, cancelled.ID, kiq.StateCancelled)
	wantState(t, b, extended.ID, kiq.StateActive)
	_, err = b.Heartbeat(ctx, ref(first), later, later.Add(time.Minute), nil)
	wantErr(t, err, backend.ErrLeaseLost)
	again := mustClaim(t, b, later, "a")
	if again.Attempt != 2 || again.LeaseID == first.LeaseID {
		t.Fatalf("reclaimed job: %+v", again)
	}
	err = b.Complete(ctx, ref(first), later)
	wantErr(t, err, backend.ErrLeaseLost)
	_, err = b.Fail(ctx, ref(first), backend.Failure{Error: kiq.JobError{Code: "late"}, Now: later})
	wantErr(t, err, backend.ErrLeaseLost)
}

// leaseOp performs one lease operation at a time.
type leaseOp struct {
	name string
	run  func(b backend.Backend, lease backend.LeaseRef, at time.Time) error
}

var leaseOps = []leaseOp{
	{"heartbeat", func(b backend.Backend, lease backend.LeaseRef, at time.Time) error {
		_, err := b.Heartbeat(context.Background(), lease, at, at.Add(time.Minute), nil)
		return err
	}},
	{"complete", func(b backend.Backend, lease backend.LeaseRef, at time.Time) error {
		return b.Complete(context.Background(), lease, at)
	}},
	{"fail", func(b backend.Backend, lease backend.LeaseRef, at time.Time) error {
		retryAt := at.Add(time.Minute)
		_, err := b.Fail(context.Background(), lease, backend.Failure{
			Error: kiq.JobError{Code: "boom", Attempt: 1, At: at}, RetryAt: &retryAt, Now: at,
		})
		return err
	}},
	{"defer", func(b backend.Backend, lease backend.LeaseRef, at time.Time) error {
		_, err := b.Defer(context.Background(), lease, backend.Deferral{
			Reason: kiq.Deferral{Code: "busy", At: at}, Error: kiq.JobError{Code: "busy", At: at}, RunAt: at.Add(time.Minute), Now: at,
		})
		return err
	}},
}

// testLeaseDeadline checks that a lease is live only strictly before its
// deadline, whether or not maintenance has run, and that a late heartbeat
// cannot revive it.
func testLeaseDeadline(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for i, op := range leaseOps {
		base := t0.Add(time.Duration(i) * time.Hour)
		deadline := base.Add(time.Minute)
		leased := func(name string) kiq.Job {
			t.Helper()
			queue := fmt.Sprintf("%s-%s", op.name, name)
			enqueue(t, b, newJob(queue, t0))
			return mustClaim(t, b, base, queue)
		}
		before, at, after := leased("before"), leased("at"), leased("after")
		if err := op.run(b, ref(before), deadline.Add(-time.Millisecond)); err != nil {
			t.Fatalf("%s just before the deadline: %v", op.name, err)
		}
		wantErr(t, op.run(b, ref(at), deadline), backend.ErrLeaseLost)
		wantErr(t, op.run(b, ref(after), deadline.Add(time.Millisecond)), backend.ErrLeaseLost)
		for _, job := range []kiq.Job{at, after} {
			got := wantState(t, b, job.ID, kiq.StateActive)
			if got.LeaseDeadline == nil || !got.LeaseDeadline.Equal(deadline) || got.LastError != nil || got.Deferrals != 0 {
				t.Fatalf("rejected %s changed the job: %+v", op.name, got)
			}
		}
		if _, err := b.Tick(ctx, backend.Tick{Now: deadline}); err != nil {
			t.Fatal(err)
		}
		for _, job := range []kiq.Job{at, after} {
			if got := wantState(t, b, job.ID, kiq.StatePending); got.LastError == nil || got.LastError.Code != kiq.FailureLeaseExpired {
				t.Fatalf("expired job after rejected %s: %+v", op.name, got)
			}
		}
		if op.name == "heartbeat" {
			// The extension made just before the deadline is live past it.
			wantState(t, b, before.ID, kiq.StateActive)
			if err := b.Complete(ctx, ref(before), deadline); err != nil {
				t.Fatalf("Complete after an in-time heartbeat: %v", err)
			}
		}
	}
}

// testExpiredReports checks that maintenance-created outcomes are never
// acknowledged as reports, even when the report's own time is before the
// deadline (for example from a replica whose clock lags).
func testExpiredReports(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	pending := enqueue(t, b, newJob("pending", t0))
	exhausted := newJob("dead", t0)
	exhausted.MaxAttempts = 1
	enqueue(t, b, exhausted)
	cancelled := enqueue(t, b, newJob("cancelled", t0))
	leases := []kiq.Job{mustClaim(t, b, t0, "pending"), mustClaim(t, b, t0, "dead"), mustClaim(t, b, t0, "cancelled")}
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute)}); err != nil || result.Expired != 3 {
		t.Fatalf("Tick: %+v %v", result, err)
	}
	want := []kiq.State{kiq.StatePending, kiq.StateDead, kiq.StateCancelled}
	for i, lease := range leases {
		for _, op := range leaseOps {
			wantErr(t, op.run(b, ref(lease), t0.Add(30*time.Second)), backend.ErrLeaseLost)
		}
		wantState(t, b, lease.ID, want[i])
	}
	wantState(t, b, pending.ID, kiq.StatePending)
	wantCounters(t, b, 3, 3, 0)
}
