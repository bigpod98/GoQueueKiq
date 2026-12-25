package backendtest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Keep these checks in the shared suite: liveness and worker identity must
// behave identically on every backend, independently of wall-clock timing.
func testWorkerHeartbeats(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	info := kiq.WorkerInfo{WorkerID: "w1", Instance: "i1", Queues: []string{"q", "other"}, Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 2, LastSeen: t0}
	if err := b.RecordWorker(ctx, info); err != nil {
		t.Fatal(err)
	}
	sibling := info
	sibling.Instance = "sibling"
	if err := b.RecordWorker(ctx, sibling); err != nil {
		t.Fatal(err)
	}
	enqueue(t, b, newJob("sibling-queue", t0))
	if _, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"sibling-queue"}, WorkerID: "w1", Instance: "sibling", LeaseID: "sibling-lease", Now: t0, Deadline: t0.Add(time.Hour)}); err != nil || !ok {
		t.Fatalf("sibling claim: %v %v", ok, err)
	}
	for range 2 {
		enqueue(t, b, newJob("q", t0))
	}
	first := mustClaim(t, b, t0, "q")
	second := mustClaim(t, b, t0, "q")
	check := func(at time.Time, active int) {
		t.Helper()
		workers, err := b.Workers(ctx, at.Add(-5*time.Minute))
		if err != nil || len(workers) != 1 {
			t.Fatalf("Workers at %s: %+v %v", at, workers, err)
		}
		want := info
		want.Active = active
		want.LastSeen = at
		if !reflect.DeepEqual(workers[0], want) {
			t.Fatalf("worker = %+v, want %+v", workers[0], want)
		}
	}
	// No fetches while every slot is busy, for longer than the presence TTL.
	for i := 1; i <= 20; i++ {
		now := t0.Add(time.Duration(i) * 20 * time.Second)
		for _, job := range []kiq.Job{first, second} {
			if _, err := b.Heartbeat(ctx, ref(job), now, now.Add(time.Minute), nil); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := b.Tick(ctx, backend.Tick{Now: now, WorkersBefore: now.Add(-5 * time.Minute), Limit: 1}); err != nil {
			t.Fatal(err)
		}
		if i > 15 {
			check(now, 2)
		}
	}
	now := t0.Add(400 * time.Second)
	// Delayed and rejected heartbeats cannot regress or advance presence.
	if _, err := b.Heartbeat(ctx, ref(first), now.Add(-time.Second), now.Add(time.Minute), nil); err != nil {
		t.Fatal(err)
	}
	wrongActive := ref(first)
	wrongActive.WorkerID = "intruder"
	if _, err := b.Heartbeat(ctx, wrongActive, now.Add(time.Second), now.Add(time.Minute), nil); !errors.Is(err, backend.ErrLeaseLost) {
		t.Fatalf("foreign active heartbeat: %v", err)
	}
	check(now, 2)
	// A delayed fetch must not undo a newer heartbeat or replace its metadata.
	old := info
	old.LastSeen = t0.Add(time.Second)
	old.Queues = []string{"outdated"}
	if err := b.RecordWorker(ctx, old); err != nil {
		t.Fatal(err)
	}
	check(now, 2)
	if err := b.Complete(ctx, ref(first), now); err != nil {
		t.Fatal(err)
	}
	check(now, 1)
	if err := b.Complete(ctx, ref(second), now); err != nil {
		t.Fatal(err)
	}
	check(now, 0)
	// Failed heartbeats cannot prolong presence, even for the previous holder.
	if _, err := b.Heartbeat(ctx, ref(first), now.Add(time.Second), now.Add(time.Minute), nil); !errors.Is(err, backend.ErrLeaseLost) {
		t.Fatalf("finished heartbeat: %v", err)
	}
	wrong := ref(second)
	wrong.WorkerID = "intruder"
	if _, err := b.Heartbeat(ctx, wrong, now.Add(time.Second), now.Add(time.Minute), nil); !errors.Is(err, backend.ErrLeaseLost) {
		t.Fatalf("foreign heartbeat: %v", err)
	}
	check(now, 0) // inclusive cutoff, then expiry one millisecond later
	workers, err := b.Workers(ctx, now)
	if err != nil || len(workers) != 1 {
		t.Fatalf("inclusive cutoff: %+v %v", workers, err)
	}
	workers, err = b.Workers(ctx, now.Add(time.Millisecond))
	if err != nil || len(workers) != 0 {
		t.Fatalf("inactive workers: %+v %v", workers, err)
	}
}

// Counts prove physical deletion happened during Tick, before any Workers read.
func testWorkerMaintenance(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for i := range 5 {
		if err := b.RecordWorker(ctx, kiq.WorkerInfo{WorkerID: "old", Instance: fmt.Sprint(i), LastSeen: t0.Add(-time.Duration(i+1) * time.Second)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, info := range []kiq.WorkerInfo{
		{WorkerID: "boundary", LastSeen: t0},
		{WorkerID: "fresh", LastSeen: t0.Add(time.Second)},
	} {
		if err := b.RecordWorker(ctx, info); err != nil {
			t.Fatal(err)
		}
	}
	// Omitting the cutoff must not let a backend choose its own TTL.
	if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(24 * time.Hour)}); err != nil || result.WorkersPruned != 0 {
		t.Fatalf("Tick without cutoff: %+v %v", result, err)
	}
	for _, want := range []int{2, 2, 1, 0} {
		result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Hour), WorkersBefore: t0, Limit: 2})
		if err != nil || result.WorkersPruned != want || result.Pruned != 0 {
			t.Fatalf("bounded worker cleanup: %+v %v, want %d workers pruned", result, err, want)
		}
	}
	workers, err := b.Workers(ctx, time.Time{})
	if err != nil || len(workers) != 2 || workers[0].WorkerID != "boundary" || workers[1].WorkerID != "fresh" {
		t.Fatalf("retained worker records: %+v %v", workers, err)
	}
	// A read filters stale entries without spending unbounded cleanup work.
	if workers, err := b.Workers(ctx, t0.Add(2*time.Second)); err != nil || len(workers) != 0 {
		t.Fatalf("stale view: %+v %v", workers, err)
	}
	for _, want := range []int{1, 0} {
		result, err := b.Tick(ctx, backend.Tick{Now: t0, WorkersBefore: t0.Add(time.Millisecond), Limit: 1})
		if err != nil || result.WorkersPruned != want {
			t.Fatalf("exclusive cutoff: %+v %v, want %d", result, err, want)
		}
	}
	// Default limits apply to presence cleanup too, rather than pruning all.
	for i := range backend.DefaultTickLimit + 1 {
		if err := b.RecordWorker(ctx, kiq.WorkerInfo{WorkerID: "backlog", Instance: fmt.Sprint(i), LastSeen: t0}); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []int{backend.DefaultTickLimit, 1, 0} {
		result, err := b.Tick(ctx, backend.Tick{Now: t0, WorkersBefore: t0.Add(time.Millisecond)})
		if err != nil || result.WorkersPruned != want {
			t.Fatalf("default worker limit: %+v %v, want %d", result, err, want)
		}
	}
}

func testConcurrentWorkerMaintenance(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for i := range 32 {
		info := kiq.WorkerInfo{WorkerID: "worker", Instance: fmt.Sprint(i), Queues: []string{"q"}, Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 2, LastSeen: t0}
		if err := b.RecordWorker(ctx, info); err != nil {
			t.Fatal(err)
		}
		info.LastSeen = t0.Add(time.Minute)
		start := make(chan struct{})
		done := make(chan error, 2)
		go func() {
			<-start
			_, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute), WorkersBefore: t0.Add(time.Second), Limit: 1})
			done <- err
		}()
		go func() {
			<-start
			done <- b.RecordWorker(ctx, info)
		}()
		close(start)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		workers, err := b.Workers(ctx, time.Time{})
		if err != nil || len(workers) != i+1 {
			t.Fatalf("refreshed worker lost: %+v %v", workers, err)
		}
		found := false
		for _, worker := range workers {
			if worker.Instance == info.Instance {
				found = true
				if !reflect.DeepEqual(worker, info) {
					t.Fatalf("refresh changed: %+v, want %+v", worker, info)
				}
			}
		}
		if !found {
			t.Fatalf("missing refreshed instance %q", info.Instance)
		}
	}
}

func testWorkerPresenceRestoration(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	info := kiq.WorkerInfo{WorkerID: "w", Instance: "i", Queues: []string{"q", "other"}, Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 3, LastSeen: t0}
	if err := b.RecordWorker(ctx, info); err != nil {
		t.Fatal(err)
	}
	enqueue(t, b, newJob("q", t0))
	job, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w", Instance: "i", LeaseID: "long", Now: t0, Deadline: t0.Add(600 * time.Second)})
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	at := t0.Add(450 * time.Second)
	result, err := b.Tick(ctx, backend.Tick{Now: at, WorkersBefore: at.Add(-5 * time.Minute)})
	if err != nil || result.WorkersPruned != 1 {
		t.Fatalf("prune: %+v %v", result, err)
	}
	if workers, err := b.Workers(ctx, time.Time{}); err != nil || len(workers) != 0 {
		t.Fatalf("pruned: %+v %v", workers, err)
	}
	if _, err := b.Heartbeat(ctx, ref(job), at, at.Add(600*time.Second), nil); err != nil {
		t.Fatal(err)
	}
	workers, err := b.Workers(ctx, at)
	info.LastSeen, info.Active = at, 1
	if err != nil || len(workers) != 1 || !reflect.DeepEqual(workers[0], info) {
		t.Fatalf("restored: %+v %v, want %+v", workers, err, info)
	}
}

func testWorkers(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for _, info := range []kiq.WorkerInfo{
		{WorkerID: "w2", Instance: "x", Queues: []string{"q"}, Labels: map[string]string{"gpu": "nvenc"}, Concurrency: 2, Active: 1, LastSeen: t0},
		{WorkerID: "w1", Instance: "x", Queues: []string{"q"}, LastSeen: t0.Add(-time.Hour)},
		{WorkerID: "w1", Instance: "y", Queues: []string{"q", "r"}, LastSeen: t0},
	} {
		if err := b.RecordWorker(ctx, info); err != nil {
			t.Fatal(err)
		}
	}
	workers, err := b.Workers(ctx, t0.Add(-time.Minute))
	if err != nil || len(workers) != 2 {
		t.Fatalf("Workers: %+v %v", workers, err)
	}
	if workers[0].WorkerID != "w1" || workers[0].Instance != "y" || len(workers[0].Queues) != 2 ||
		workers[1].WorkerID != "w2" || workers[1].Labels["gpu"] != "nvenc" || workers[1].Active != 0 ||
		!workers[1].LastSeen.Equal(t0) {
		t.Fatalf("Workers: %+v", workers)
	}
}
