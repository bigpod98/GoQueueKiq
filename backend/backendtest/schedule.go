package backendtest

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testSchedules(t *testing.T, b backend.Backend) {
	ctx := t.Context()
	update := func(change backend.ScheduleChange, primary bool, want error) {
		t.Helper()
		ok, err := b.ChangeSchedule(ctx, change)
		if ok != primary || !errors.Is(err, want) {
			t.Fatalf("change returned %v %v, want %v %v", ok, err, primary, want)
		}
	}
	due := func(limit int, want ...string) {
		t.Helper()
		names, err := b.DueSchedules(ctx, t0, limit)
		if err != nil || !slices.Equal(names, want) {
			t.Fatalf("due names %v %v, want %v", names, err, want)
		}
	}
	_, err := b.Schedule(ctx, "a")
	wantErr(t, err, backend.ErrNotFound)
	for _, name := range []string{"z", "a", "c", "b", "paused"} {
		at := t0
		s := backend.ScheduleRecord{
			Schedule: kiq.Schedule{Name: name, Queue: "q", Type: "t", IntervalSeconds: 1, NextRun: &at},
			Version:  "first", Template: "opaque", Through: t0.Add(-time.Hour),
		}
		switch name {
		case "c":
			at = at.Add(-time.Millisecond)
		case "z":
			at = at.Add(time.Millisecond)
		case "paused":
			s.NextRun, s.Paused = nil, true
		}
		update(backend.ScheduleChange{Name: name, Next: &s}, true, nil)
		at = at.Add(time.Hour) // no alias of caller memory
	}
	due(0)
	due(2, "c", "a")
	due(10, "c", "a", "b")
	list, err := b.Schedules(ctx)
	if err != nil || len(list) != 5 || list[0].Name != "a" || list[3].Name != "paused" ||
		!list[3].Paused || list[3].NextRun != nil || list[4].Name != "z" {
		t.Fatalf("schedules: %+v %v", list, err)
	}
	*list[0].NextRun = t0.Add(time.Hour)
	old, err := b.Schedule(ctx, "a")
	if err != nil || old.Version != "first" || old.Template != "opaque" || !old.NextRun.Equal(t0) {
		t.Fatalf("schedule: %+v %v", old, err)
	}
	*old.NextRun = t0.Add(time.Hour)
	due(10, "c", "a", "b")

	// Reject a manual run and advance an automatic one without a job.
	prior := enqueue(t, b, newJob("q", t0))
	job := newJob("q", t0)
	next := old
	next.Version = "second"
	next.LastRun, next.LastJobID = &job.CreatedAt, job.ID
	change := backend.ScheduleChange{Name: "a", Next: &next, CheckID: prior.ID, Job: &job}
	update(change, false, backend.ErrScheduleChanged)
	change.Expected = old.Version
	update(change, false, backend.ErrScheduleBusy)
	due(10, "c", "a", "b")
	skip := next.Schedule
	skip.LastRun, skip.LastJobID = &prior.CreatedAt, prior.ID
	change.IfBusy = &skip
	update(change, false, nil)
	due(10, "c", "b")
	if got, err := b.Schedule(ctx, "a"); err != nil || got.Version != "second" || got.LastJobID != prior.ID {
		t.Fatalf("skip: %+v %v", got, err)
	}
	if _, err := b.Get(ctx, job.ID); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("skipped job exists: %v", err)
	}
	if _, err := b.Cancel(ctx, prior.ID, t0); err != nil {
		t.Fatal(err)
	}
	next.Version, change.Expected = "third", "second"
	update(change, true, nil)
	update(change, false, backend.ErrScheduleChanged)
	if got := mustClaim(t, b, t0, "q"); got.ID != job.ID {
		t.Fatalf("claimed %s, want %s", got.ID, job.ID)
	}
	update(backend.ScheduleChange{Name: "a", Expected: "second"}, false, backend.ErrScheduleChanged)
	update(backend.ScheduleChange{Name: "a", Expected: "third"}, true, nil)
	_, err = b.Schedule(ctx, "a")
	wantErr(t, err, backend.ErrNotFound)
	wantState(t, b, job.ID, kiq.StateActive)
	// Recreating a name cannot authorize an old proposal.
	old.Version = "new"
	update(backend.ScheduleChange{Name: "a", Next: &old}, true, nil)
	update(change, false, backend.ErrScheduleChanged)
}

func testConcurrentOccurrence(t *testing.T, b backend.Backend) {
	ctx := t.Context()
	at := t0
	s := backend.ScheduleRecord{
		Schedule: kiq.Schedule{Name: "race", Queue: "q", Type: "test.job", NextRun: &at, IntervalSeconds: 1},
		Version:  "original", Template: "opaque", Through: t0.Add(-time.Second),
	}
	create := backend.ScheduleChange{Name: s.Name, Next: &s}
	if _, err := b.ChangeSchedule(ctx, create); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	winners := make(chan backend.ScheduleChange, 16)
	for range cap(winners) {
		job := newJob("q", t0)
		job.Args = []byte(strings.Repeat("[", 1100) + "1e9999" + strings.Repeat("]", 1100))
		job.Requires = map[string]string{"group": "green"}
		wg.Go(func() {
			next := s
			due := at.Add(time.Second)
			next.Version, next.NextRun = kiq.NewToken(), &due
			next.LastRun, next.LastJobID = &at, job.ID
			change := backend.ScheduleChange{Name: s.Name, Expected: s.Version, Next: &next, Job: &job}
			if ok, err := b.ChangeSchedule(ctx, change); err == nil && ok {
				winners <- change
			} else if !errors.Is(err, backend.ErrScheduleChanged) {
				t.Errorf("race result %v %v", ok, err)
			}
		})
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("got %d winners", len(winners))
	}
	win := <-winners
	record, err := b.Schedule(ctx, s.Name)
	if err != nil || record.LastJobID != win.Job.ID || !record.NextRun.Equal(at.Add(time.Second)) {
		t.Fatalf("winner: %+v %v", record, err)
	}
	if queue, err := b.Queue(ctx, "q", t0); err != nil || queue.Pending != 1 {
		t.Fatalf("queue: %+v %v", queue, err)
	}
	if _, ok := claim(t, b, t0, nil, "q"); ok {
		t.Fatal("requirement was lost")
	}
	got, ok := claim(t, b, t0, win.Job.Requires, "q")
	if !ok || got.ID != win.Job.ID || !slices.Equal(got.Args, win.Job.Args) {
		t.Fatal("claim did not return winning job and payload")
	}
	if err := b.Complete(ctx, ref(got), t0); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, got.ID); err != nil {
		t.Fatal(err)
	}
	_, err = b.ChangeSchedule(ctx, win)
	wantErr(t, err, backend.ErrScheduleChanged)
	_, err = b.Get(ctx, got.ID)
	wantErr(t, err, backend.ErrNotFound)

	// Lose the original registration response, then replay it after the
	// occurrence ran, the job was deleted and the schedule was removed.
	if _, err := b.ChangeSchedule(ctx, backend.ScheduleChange{Name: s.Name, Expected: record.Version}); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.ChangeSchedule(ctx, create); err != nil || !ok {
		t.Fatalf("replayed registration: %v %v", ok, err)
	}
	_, err = b.Schedule(ctx, s.Name)
	wantErr(t, err, backend.ErrNotFound)
	if names, err := b.DueSchedules(ctx, at, 1); err != nil || len(names) != 0 {
		t.Fatalf("replayed registration made an occurrence due: %v %v", names, err)
	}
	if _, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: t0}); err != nil {
		t.Fatal(err)
	}
	_, err = b.ChangeSchedule(ctx, create)
	wantErr(t, err, backend.ErrOperationExpired)
	_, err = b.Schedule(ctx, s.Name)
	wantErr(t, err, backend.ErrNotFound)
}
