package backendtest

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func pause(t *testing.T, b backend.Backend, queue string, at time.Time) kiq.QueueStats {
	t.Helper()
	stats, err := b.PauseQueue(context.Background(), queue, at)
	if err != nil {
		t.Fatalf("PauseQueue %s: %v", queue, err)
	}
	return stats
}

func resume(t *testing.T, b backend.Backend, queue string, at time.Time) kiq.QueueStats {
	t.Helper()
	stats, err := b.ResumeQueue(context.Background(), queue, at)
	if err != nil {
		t.Fatalf("ResumeQueue %s: %v", queue, err)
	}
	return stats
}

func wantQueue(t *testing.T, what string, got kiq.QueueStats, name string, pending int64, latency float64, pausedAt *time.Time) {
	t.Helper()
	ok := got.Name == name && got.Pending == pending && got.LatencySeconds == latency && got.Paused == (pausedAt != nil)
	if pausedAt == nil {
		ok = ok && got.PausedAt == nil
	} else {
		ok = ok && got.PausedAt != nil && got.PausedAt.Equal(*pausedAt)
	}
	if !ok {
		t.Fatalf("%s: %+v (pausedAt %v), want %s pending %d latency %v pausedAt %v",
			what, got, got.PausedAt, name, pending, latency, pausedAt)
	}
}

func queues(t *testing.T, b backend.Backend, at time.Time) map[string]kiq.QueueStats {
	t.Helper()
	list, err := b.Queues(context.Background(), at)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]kiq.QueueStats{}
	for _, queue := range list {
		byName[queue.Name] = queue
	}
	return byName
}

// testQueuePause checks that a paused queue issues no leases while claims
// still reach other queues, that pause and resume are idempotent, and how
// pause state appears in queue summaries, including for empty and unknown
// queues.
func testQueuePause(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	first := enqueue(t, b, newJob("maint", t0.Add(-time.Minute)))
	second := enqueue(t, b, newJob("maint", t0))
	other := enqueue(t, b, newJob("other", t0))

	pausedAt := t0.Add(time.Second)
	wantQueue(t, "PauseQueue", pause(t, b, "maint", pausedAt), "maint", 2, 61, &pausedAt)
	if job, ok := claim(t, b, t0.Add(2*time.Second), nil, "maint"); ok {
		t.Fatalf("claimed %s from a paused queue", job.ID)
	}
	if got := mustClaim(t, b, t0.Add(2*time.Second), "maint", "other"); got.ID != other.ID {
		t.Fatalf("claimed %s, want %s from the unpaused queue", got.ID, other.ID)
	}
	// Repeating keeps the original pause time.
	wantQueue(t, "repeated PauseQueue", pause(t, b, "maint", t0.Add(time.Hour)), "maint", 2, 3660, &pausedAt)

	// Enqueueing still works; the job waits.
	third := enqueue(t, b, newJob("maint", t0))
	if job, ok := claim(t, b, t0.Add(4*time.Second), nil, "maint", "other"); ok {
		t.Fatalf("claimed %s while its queue was paused", job.ID)
	}

	// Pausing an unknown queue makes it known; resuming one does not.
	emptyAt := t0.Add(5 * time.Second)
	wantQueue(t, "PauseQueue empty", pause(t, b, "empty", emptyAt), "empty", 0, 0, &emptyAt)
	wantQueue(t, "ResumeQueue unknown", resume(t, b, "never", t0), "never", 0, 0, nil)
	unknown, err := b.Queue(ctx, "unknown", t0)
	if err != nil {
		t.Fatal(err)
	}
	wantQueue(t, "Queue unknown", unknown, "unknown", 0, 0, nil)
	got, err := b.Queue(ctx, "maint", t0.Add(9*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	wantQueue(t, "Queue paused", got, "maint", 3, 69, &pausedAt)
	listed := queues(t, b, t0.Add(9*time.Second))
	if len(listed) != 3 {
		t.Fatalf("Queues lists %v, want maint, other, and empty", listed)
	}
	wantQueue(t, "Queues maint", listed["maint"], "maint", 3, 69, &pausedAt)
	wantQueue(t, "Queues empty", listed["empty"], "empty", 0, 0, &emptyAt)
	wantQueue(t, "Queues other", listed["other"], "other", 0, 0, nil)

	resumeAt := t0.Add(10 * time.Second)
	wantQueue(t, "ResumeQueue", resume(t, b, "maint", resumeAt), "maint", 3, 70, nil)
	wantQueue(t, "repeated ResumeQueue", resume(t, b, "maint", resumeAt), "maint", 3, 70, nil)
	for _, want := range []kiq.Job{first, second, third} {
		if got := mustClaim(t, b, resumeAt, "maint"); got.ID != want.ID || got.Attempt != 1 {
			t.Fatalf("claimed %s attempt %d after resume, want %s attempt 1", got.ID, got.Attempt, want.ID)
		}
	}
	if listed := queues(t, b, resumeAt); listed["maint"].Paused || !listed["empty"].Paused {
		t.Fatalf("Queues after resume: %+v", listed)
	}
	// Pausing again after a resume records the new time.
	again := t0.Add(time.Minute)
	wantQueue(t, "PauseQueue after resume", pause(t, b, "maint", again), "maint", 0, 0, &again)
}

// testPausePreservesJobs checks that pausing changes no waiting job and
// that maintenance, cancel, retry, delete, list, and unique keys keep
// working on a paused queue.
func testPausePreservesJobs(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	unique := newJob("maint", t0)
	unique.UniqueKey = "maint-unique"
	unique.Requires = map[string]string{"gpu": "nvenc"}
	unique.TimeoutSeconds = 60
	unique.MaxAttempts = 7
	enqueue(t, b, unique)
	scheduled := enqueue(t, b, newJob("maint", t0.Add(time.Minute)))
	retried := enqueue(t, b, newJob("maint", t0))
	// unique requires gpu, so the unlabelled claim takes retried.
	lease := mustClaim(t, b, t0, "maint")
	if lease.ID != retried.ID {
		t.Fatalf("claimed %s, want %s", lease.ID, retried.ID)
	}
	retryAt := t0.Add(time.Minute)
	if state := fail(t, b, lease, t0, &retryAt); state != kiq.StateRetrying {
		t.Fatalf("Fail: %s", state)
	}
	expiring := enqueue(t, b, newJob("maint", t0))
	expiringLease := mustClaim(t, b, t0, "maint")
	if expiringLease.ID != expiring.ID {
		t.Fatalf("claimed %s, want %s", expiringLease.ID, expiring.ID)
	}
	done := enqueue(t, b, newJob("maint", t0))
	if lease := mustClaim(t, b, t0, "maint"); lease.ID != done.ID {
		t.Fatalf("claimed %s, want %s", lease.ID, done.ID)
	} else if err := b.Complete(ctx, ref(lease), t0); err != nil {
		t.Fatal(err)
	}
	cancelled := enqueue(t, b, newJob("maint", t0))
	ids := []string{unique.ID, scheduled.ID, retried.ID, expiring.ID, cancelled.ID, done.ID}
	before := map[string]kiq.Job{}
	for _, id := range ids {
		before[id] = get(t, b, id)
	}

	pause(t, b, "maint", t0.Add(time.Second))
	for _, id := range ids {
		if after := get(t, b, id); !reflect.DeepEqual(after, before[id]) {
			t.Fatalf("pausing changed job %s:\n%+v\nwant\n%+v", id, after, before[id])
		}
	}

	// Unique keys still deduplicate.
	duplicate := newJob("maint", t0)
	duplicate.UniqueKey = unique.UniqueKey
	held, created, err := b.Enqueue(ctx, duplicate)
	if err != nil || created || held.ID != unique.ID {
		t.Fatalf("duplicate enqueue while paused: %s %v %v", held.ID, created, err)
	}
	if held, err := b.GetByUniqueKey(ctx, unique.UniqueKey); err != nil || held.ID != unique.ID {
		t.Fatalf("GetByUniqueKey while paused: %s %v", held.ID, err)
	}

	// Maintenance promotes due jobs and expires leases, but nothing can be
	// claimed.
	due := t0.Add(2 * time.Minute)
	result, err := b.Tick(ctx, backend.Tick{Now: due})
	if err != nil || result.Promoted != 2 || result.Expired != 1 {
		t.Fatalf("Tick while paused: %+v %v", result, err)
	}
	for _, id := range []string{scheduled.ID, retried.ID, expiring.ID} {
		wantState(t, b, id, kiq.StatePending)
	}
	if job, ok := claim(t, b, due, map[string]string{"gpu": "nvenc"}, "maint"); ok {
		t.Fatalf("claimed %s from a paused queue", job.ID)
	}

	// Cancel, retry, delete, and list work.
	if job, err := b.Cancel(ctx, cancelled.ID, due); err != nil || job.State != kiq.StateCancelled {
		t.Fatalf("Cancel while paused: %+v %v", job, err)
	}
	if job, err := b.Retry(ctx, cancelled.ID, due); err != nil || job.State != kiq.StatePending {
		t.Fatalf("Retry while paused: %+v %v", job, err)
	}
	if err := b.Delete(ctx, done.ID); err != nil {
		t.Fatalf("Delete while paused: %v", err)
	}
	list, err := b.List(ctx, backend.ListQuery{State: kiq.StatePending, Queue: "maint", Limit: 10})
	if err != nil || len(list.Jobs) != 5 {
		t.Fatalf("List while paused: %d jobs %v", len(list.Jobs), err)
	}
	if got, err := b.Queue(ctx, "maint", due); err != nil || got.Pending != 5 || !got.Paused {
		t.Fatalf("Queue while paused: %+v %v", got, err)
	}

	// Resuming hands the jobs out oldest first with their attempts intact.
	resume(t, b, "maint", due)
	labels := map[string]string{"gpu": "nvenc"}
	claimed := map[string]kiq.Job{}
	for range 5 {
		job, ok := claim(t, b, due, labels, "maint")
		if !ok {
			t.Fatalf("nothing claimable after resume; claimed %d", len(claimed))
		}
		claimed[job.ID] = job
	}
	if got := claimed[unique.ID]; got.Attempt != 1 || got.UniqueKey != unique.UniqueKey || got.MaxAttempts != 7 ||
		got.TimeoutSeconds != 60 || got.Requires["gpu"] != "nvenc" {
		t.Fatalf("unique job after resume: %+v", got)
	}
	if got := claimed[retried.ID]; got.Attempt != 2 || got.LastError == nil || got.LastError.Code != "boom" {
		t.Fatalf("retried job after resume: %+v", got)
	}
	if got := claimed[expiring.ID]; got.Attempt != 2 || got.LastError == nil || got.LastError.Code != kiq.FailureLeaseExpired {
		t.Fatalf("expired job after resume: %+v", got)
	}
	if got := claimed[cancelled.ID]; got.Attempt != 1 {
		t.Fatalf("manually retried job after resume: %+v", got)
	}
	if _, ok := claimed[scheduled.ID]; !ok {
		t.Fatalf("scheduled job not claimed after resume: %v", claimed)
	}
}

// testPauseActiveLeases checks that jobs active when their queue is paused
// keep heartbeating, observe cancellation, and complete, fail, or defer
// normally, with replay receipts intact.
func testPauseActiveLeases(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	var leases []kiq.Job
	for range 4 {
		enqueue(t, b, newJob("maint", t0))
		leases = append(leases, mustClaim(t, b, t0, "maint"))
	}
	waiting := enqueue(t, b, newJob("maint", t0))
	pause(t, b, "maint", t0)
	at := t0.Add(time.Second)

	progress := &kiq.Progress{Fraction: 0.5, Message: "half", UpdatedAt: at}
	if beat, err := b.Heartbeat(ctx, ref(leases[0]), at, at.Add(time.Minute), progress); err != nil || beat.Cancel {
		t.Fatalf("Heartbeat while paused: %+v %v", beat, err)
	}
	if err := b.Complete(ctx, ref(leases[0]), at); err != nil {
		t.Fatalf("Complete while paused: %v", err)
	}
	if err := b.Complete(ctx, ref(leases[0]), at.Add(time.Second)); err != nil {
		t.Fatalf("repeated Complete while paused: %v", err)
	}
	retryAt := at.Add(time.Minute)
	if state := fail(t, b, leases[1], at, &retryAt); state != kiq.StateRetrying {
		t.Fatalf("Fail while paused: %s", state)
	}
	if state, err := b.Defer(ctx, ref(leases[2]), deferral(leases[2], at, at.Add(time.Minute))); err != nil || state != kiq.StateDeferred {
		t.Fatalf("Defer while paused: %s %v", state, err)
	}

	// Cancellation before completion still fences Complete.
	if job, err := b.Cancel(ctx, leases[3].ID, at); err != nil || job.State != kiq.StateActive || !job.CancelRequested {
		t.Fatalf("Cancel active while paused: %+v %v", job, err)
	}
	wantErr(t, b.Complete(ctx, ref(leases[3]), at), backend.ErrCancellationRequested)
	if beat, err := b.Heartbeat(ctx, ref(leases[3]), at, at.Add(time.Minute), nil); err != nil || !beat.Cancel {
		t.Fatalf("Heartbeat after cancel while paused: %+v %v", beat, err)
	}
	if state := fail(t, b, leases[3], at, nil); state != kiq.StateCancelled {
		t.Fatalf("Fail after cancel while paused: %s", state)
	}

	wantState(t, b, leases[0].ID, kiq.StateCompleted)
	wantState(t, b, leases[1].ID, kiq.StateRetrying)
	wantState(t, b, leases[2].ID, kiq.StateDeferred)
	wantState(t, b, leases[3].ID, kiq.StateCancelled)
	wantState(t, b, waiting.ID, kiq.StatePending)
	wantCounters(t, b, 3, 2, 1)
	if job, ok := claim(t, b, at, nil, "maint"); ok {
		t.Fatalf("claimed %s while paused", job.ID)
	}
}

// testConcurrentPauseClaims races claimers against a pause, which the
// claimer recording the total/4th claim makes while the others keep
// claiming: every claim that starts after PauseQueue returned must find the
// queue paused, and every job is claimed at most once.
func testConcurrentPauseClaims(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	const total = 200
	for range total {
		enqueue(t, b, newJob("q", t0))
	}
	var paused atomic.Bool
	var mu sync.Mutex
	claimed := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				afterPause := paused.Load()
				job, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: kiq.NewToken(),
					Now: t0, Deadline: t0.Add(time.Minute)})
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				if afterPause {
					t.Errorf("claim started after the pause returned %s", job.ID)
					return
				}
				mu.Lock()
				claimed[job.ID]++
				n := len(claimed)
				mu.Unlock()
				if n == total/4 {
					if _, err := b.PauseQueue(ctx, "q", t0); err != nil {
						t.Error(err)
						return
					}
					paused.Store(true)
				}
			}
		})
	}
	wg.Wait()
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("job %s claimed %d times", id, count)
		}
	}
	stats := stats(t, b)
	if stats.States[kiq.StateActive] != int64(len(claimed)) || stats.States[kiq.StatePending] != int64(total-len(claimed)) {
		t.Fatalf("claimed %d; states %+v", len(claimed), stats.States)
	}
	if stats.States[kiq.StatePending] == 0 {
		t.Fatal("the pause came too late to leave jobs pending")
	}
}
