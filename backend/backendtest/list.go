package backendtest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testList(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	var want []string
	for i := range 5 {
		job := enqueue(t, b, newJob("a", t0.Add(-time.Duration(5-i)*time.Minute)))
		want = append(want, job.ID)
	}
	other := enqueue(t, b, newJob("b", t0.Add(-time.Hour)))
	var got []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("too many pages")
		}
		list, err := b.List(ctx, backend.ListQuery{State: kiq.StatePending, Queue: "a", Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Jobs) > 2 {
			t.Fatalf("page of %d jobs", len(list.Jobs))
		}
		for _, job := range list.Jobs {
			got = append(got, job.ID)
		}
		if list.NextCursor == "" {
			break
		}
		cursor = list.NextCursor
	}
	if len(got) != len(want) {
		t.Fatalf("listed %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("listed %v, want %v", got, want)
		}
	}
	all, err := b.List(ctx, backend.ListQuery{State: kiq.StatePending, Limit: 100})
	if err != nil || len(all.Jobs) != 6 || all.Jobs[0].ID != other.ID || all.NextCursor != "" {
		t.Fatalf("List across queues: %d jobs %v", len(all.Jobs), err)
	}
	empty, err := b.List(ctx, backend.ListQuery{State: kiq.StateDead, Limit: 10})
	if err != nil || empty.Jobs == nil || len(empty.Jobs) != 0 {
		t.Fatalf("List empty state: %+v %v", empty, err)
	}
	_, err = b.List(ctx, backend.ListQuery{State: kiq.StatePending, Limit: 10, Cursor: "not-a-cursor"})
	wantErr(t, err, backend.ErrInvalidCursor)
}

// place enqueues a job on queue and drives it into state, acting at at.
// Each job requires its own ID as a label, so a claim takes exactly it.
func place(t *testing.T, b backend.Backend, queue string, state kiq.State, at time.Time) kiq.Job {
	t.Helper()
	ctx := context.Background()
	job := newJob(queue, at.Add(-time.Hour))
	if state == kiq.StateScheduled {
		job = newJob(queue, at.Add(time.Hour))
	}
	job.Requires = map[string]string{"job": job.ID}
	enqueue(t, b, job)
	switch state {
	case kiq.StateScheduled, kiq.StatePending:
		return job
	case kiq.StateCancelled:
		if _, err := b.Cancel(ctx, job.ID, at); err != nil {
			t.Fatal(err)
		}
		return job
	}
	claimed, ok := claim(t, b, at, job.Requires, queue)
	if !ok || claimed.ID != job.ID {
		t.Fatalf("claimed %q %v, want %s", claimed.ID, ok, job.ID)
	}
	var err error
	switch state {
	case kiq.StateCompleted:
		err = b.Complete(ctx, ref(claimed), at)
	case kiq.StateDead:
		fail(t, b, claimed, at, nil)
	case kiq.StateRetrying:
		retryAt := at.Add(time.Hour)
		fail(t, b, claimed, at, &retryAt)
	case kiq.StateDeferred:
		_, err = b.Defer(ctx, ref(claimed), deferral(claimed, at, at.Add(time.Hour)))
	}
	if err != nil {
		t.Fatal(err)
	}
	return claimed
}

// listAll pages through a state with a small limit and returns the IDs.
func listAll(t *testing.T, b backend.Backend, state kiq.State, queue string, limit int) []string {
	t.Helper()
	var ids []string
	cursor := ""
	for pages := 0; ; pages++ {
		if pages > 2000 {
			t.Fatal("too many pages")
		}
		list, err := b.List(context.Background(), backend.ListQuery{State: state, Queue: queue, Limit: limit, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Jobs) > limit {
			t.Fatalf("page of %d jobs, limit %d", len(list.Jobs), limit)
		}
		for _, job := range list.Jobs {
			if job.State != state || (queue != "" && job.Queue != queue) {
				t.Fatalf("listing %s %q returned %s %s %q", state, queue, job.ID, job.State, job.Queue)
			}
			ids = append(ids, job.ID)
		}
		if list.NextCursor == "" {
			return ids
		}
		cursor = list.NextCursor
	}
}

func wantIDs(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: listed %d %v, want %d %v", what, len(got), got, len(want), want)
	}
}

// testListQueueStates lists a small queue among a large one in every state,
// and follows its jobs through the transitions that move them between
// states, so per-queue indexes stay exact.
func testListQueueStates(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	const big, small = 60, 3
	want := map[kiq.State][]kiq.Job{}
	at := t0.Add(-time.Hour)
	for _, state := range kiq.States {
		for i := range big + small {
			at = at.Add(time.Millisecond)
			if i%(big/small) == big/small-1 {
				want[state] = append(want[state], place(t, b, "small", state, at))
			} else {
				place(t, b, "big", state, at)
			}
		}
	}
	ids := func(jobs []kiq.Job) []string {
		var out []string
		for _, job := range jobs {
			out = append(out, job.ID)
		}
		return out
	}
	for _, state := range kiq.States {
		wantIDs(t, string(state)+" small", listAll(t, b, state, "small", 2), ids(want[state]))
		if got := listAll(t, b, state, "big", 7); len(got) != big {
			t.Fatalf("%s big: listed %d jobs, want %d", state, len(got), big)
		}
		if got := listAll(t, b, state, "", 50); len(got) != big+small {
			t.Fatalf("%s: listed %d jobs, want %d", state, len(got), big+small)
		}
		if got := listAll(t, b, state, "missing", 5); len(got) != 0 {
			t.Fatalf("%s missing: listed %v", state, got)
		}
	}

	// A heartbeat reorders the active index of the job's queue.
	active := want[kiq.StateActive]
	if _, err := b.Heartbeat(ctx, ref(active[0]), *active[0].StartedAt, t0.Add(30*time.Minute), nil); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, "active small after heartbeat", listAll(t, b, kiq.StateActive, "small", 2),
		ids([]kiq.Job{active[1], active[2], active[0]}))

	// A manual retry moves a dead job to pending.
	retried := want[kiq.StateDead][0]
	if _, err := b.Retry(ctx, retried.ID, t0); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, "dead small after retry", listAll(t, b, kiq.StateDead, "small", 2), ids(want[kiq.StateDead][1:]))
	wantIDs(t, "pending small after retry", listAll(t, b, kiq.StatePending, "small", 2),
		append(ids(want[kiq.StatePending]), retried.ID))

	// Maintenance promotes scheduled, retrying, and deferred jobs and expires
	// leases, leaving every small unfinished job pending.
	later := t0.Add(3 * time.Hour)
	if _, err := b.Tick(ctx, backend.Tick{Now: later}); err != nil {
		t.Fatal(err)
	}
	var pending []string
	for _, state := range []kiq.State{kiq.StateScheduled, kiq.StatePending, kiq.StateActive, kiq.StateRetrying, kiq.StateDeferred} {
		pending = append(pending, ids(want[state])...)
	}
	pending = append(pending, retried.ID)
	got := listAll(t, b, kiq.StatePending, "small", 2)
	slices.Sort(got)
	slices.Sort(pending)
	wantIDs(t, "pending small after tick", got, pending)
	for _, state := range []kiq.State{kiq.StateScheduled, kiq.StateActive, kiq.StateRetrying, kiq.StateDeferred} {
		wantIDs(t, string(state)+" small after tick", listAll(t, b, state, "small", 2), nil)
	}

	// Pruning and deleting remove finished jobs from their queue's index.
	if err := b.Delete(ctx, want[kiq.StateCompleted][0].ID); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, "completed small after delete", listAll(t, b, kiq.StateCompleted, "small", 2), ids(want[kiq.StateCompleted][1:]))
	if _, err := b.Tick(ctx, backend.Tick{Now: later, CompletedBefore: later, DeadBefore: later}); err != nil {
		t.Fatal(err)
	}
	for _, state := range []kiq.State{kiq.StateCompleted, kiq.StateCancelled, kiq.StateDead} {
		wantIDs(t, string(state)+" small after prune", listAll(t, b, state, "small", 2), nil)
	}
}
