package backendtest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testClaimOrder(t *testing.T, b backend.Backend) {
	older := enqueue(t, b, newJob("low", t0.Add(-time.Hour)))
	first := enqueue(t, b, newJob("high", t0.Add(-time.Minute)))
	second := enqueue(t, b, newJob("high", t0))
	scheduled := enqueue(t, b, newJob("high", t0.Add(time.Hour)))
	for _, want := range []string{first.ID, second.ID, older.ID} {
		got := mustClaim(t, b, t0, "high", "low")
		if got.ID != want {
			t.Fatalf("claimed %s, want %s", got.ID, want)
		}
		if got.State != kiq.StateActive || got.Attempt != 1 || got.LeaseID == "" || got.WorkerID != "w1" ||
			got.Instance != "i1" || got.LeaseDeadline == nil || !got.LeaseDeadline.Equal(t0.Add(time.Minute)) ||
			got.StartedAt == nil || !got.StartedAt.Equal(t0) {
			t.Fatalf("claimed job: %+v", got)
		}
	}
	if job, ok := claim(t, b, t0, nil, "high", "low"); ok {
		t.Fatalf("claimed %s (scheduled %s) before it was due", job.ID, scheduled.ID)
	}
	if _, ok := claim(t, b, t0, nil, "missing"); ok {
		t.Fatal("claimed from an unknown queue")
	}
}

func testRequirements(t *testing.T, b backend.Backend) {
	gpu := newJob("q", t0.Add(-time.Second))
	gpu.Requires = map[string]string{"gpu": "nvenc", "os": "windows"}
	enqueue(t, b, gpu)
	plain := enqueue(t, b, newJob("q", t0))
	got, ok := claim(t, b, t0, map[string]string{"gpu": "nvenc"}, "q")
	if !ok || got.ID != plain.ID {
		t.Fatalf("partially matching worker claimed %v %v, want %s", got.ID, ok, plain.ID)
	}
	got, ok = claim(t, b, t0, map[string]string{"gpu": "nvenc", "os": "windows", "extra": "x"}, "q")
	if !ok || got.ID != gpu.ID {
		t.Fatalf("matching worker claimed %v %v, want %s", got.ID, ok, gpu.ID)
	}
}

// Removing a requirement set's head must leave claims ordered across sets,
// rather than giving that set's replacement priority over older eligible jobs.
func testClaimOrderAfterCancellation(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	linux := map[string]string{"os": "linux"}
	oldest := newJob("q", t0.Add(-time.Hour))
	oldest.Requires = linux
	enqueue(t, b, oldest)
	incompatible := newJob("q", t0.Add(-time.Hour))
	incompatible.Requires = map[string]string{"os": "windows"}
	enqueue(t, b, incompatible)
	other := enqueue(t, b, newJob("q", t0.Add(-time.Minute)))
	replacement := newJob("q", t0)
	replacement.Requires = linux
	enqueue(t, b, replacement)
	if cancelled, err := b.Cancel(ctx, oldest.ID, t0); err != nil || cancelled.State != kiq.StateCancelled {
		t.Fatalf("Cancel oldest: %+v %v", cancelled, err)
	}
	for _, id := range []string{other.ID, replacement.ID} {
		got, ok := claim(t, b, t0, linux, "q")
		if !ok || got.ID != id || got.Attempt != 1 {
			t.Fatalf("claim after cancellation: %+v %v, want %s on attempt 1", got, ok, id)
		}
	}
	if got, ok := claim(t, b, t0, linux, "q"); ok {
		t.Fatalf("claimed cancelled, incompatible, or already leased job: %+v", got)
	}
	if got := get(t, b, oldest.ID); got.State != kiq.StateCancelled || got.Attempt != 0 {
		t.Fatalf("claim changed cancelled job: %+v", got)
	}
}

// testClaimPastIncompatible puts more incompatible jobs ahead of the
// eligible ones than one claim may inspect at once, both sharing one
// requirement set and each with its own, and checks that a claim still
// takes the oldest eligible job of the first queue that has one.
func testClaimPastIncompatible(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	linux := map[string]string{"os": "linux"}
	var gpu, hosts []kiq.Job
	for i := range 250 {
		job := newJob("high", t0.Add(-time.Hour))
		job.Requires = map[string]string{"gpu": "nvenc"}
		gpu = append(gpu, enqueue(t, b, job))
		job = newJob("high", t0.Add(-time.Hour))
		job.Requires = map[string]string{"host": fmt.Sprintf("h%d", i)}
		hosts = append(hosts, enqueue(t, b, job))
	}
	superset := newJob("high", t0.Add(-time.Hour))
	superset.Requires = map[string]string{"os": "linux", "gpu": "nvenc"}
	enqueue(t, b, superset)
	low := enqueue(t, b, newJob("low", t0.Add(-2*time.Hour)))
	// Equal run times are claimed in ID order, whatever the requirements.
	tiedFirst := newJob("high", t0)
	tiedFirst.Requires = linux
	enqueue(t, b, tiedFirst)
	tiedSecond := enqueue(t, b, newJob("high", t0))
	earlier := newJob("high", t0.Add(-time.Minute))
	earlier.Requires = linux
	enqueue(t, b, earlier)
	for _, want := range []string{earlier.ID, tiedFirst.ID, tiedSecond.ID, low.ID} {
		got, ok := claim(t, b, t0, linux, "high", "low")
		if !ok || got.ID != want {
			t.Fatalf("claimed %q %v, want %s", got.ID, ok, want)
		}
	}
	if got, ok := claim(t, b, t0, linux, "high", "low"); ok {
		t.Fatalf("claimed incompatible job %s %v", got.ID, got.Requires)
	}
	if got, ok := claim(t, b, t0, map[string]string{"host": "h249"}, "high"); !ok || got.ID != hosts[249].ID {
		t.Fatalf("claimed %q %v, want the last host job %s", got.ID, ok, hosts[249].ID)
	}
	if got, ok := claim(t, b, t0, map[string]string{"gpu": "nvenc"}, "low", "high"); !ok || got.ID != gpu[0].ID {
		t.Fatalf("claimed %q %v, want the oldest gpu job %s", got.ID, ok, gpu[0].ID)
	}
	stats, err := b.Stats(ctx)
	if err != nil || stats.States[kiq.StatePending] != 499 || stats.States[kiq.StateActive] != 6 {
		t.Fatalf("Stats: %+v %v", stats.States, err)
	}
}

// testConcurrentRequirementClaims races claimers over eligible jobs spread
// among many incompatible requirement sets.
func testConcurrentRequirementClaims(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	variants := []map[string]string{nil, {"os": "linux"}, {"os": "linux", "gpu": "nvenc"}}
	eligible := map[string]bool{}
	const total = 320
	for i := range total {
		job := newJob("q", t0.Add(-time.Duration(total-i)*time.Millisecond))
		if i%8 == 7 {
			job.Requires = variants[(i/8)%len(variants)]
			eligible[enqueue(t, b, job).ID] = true
			continue
		}
		job.Requires = map[string]string{"host": fmt.Sprintf("h%d", i)}
		enqueue(t, b, job)
	}
	labels := map[string]string{"os": "linux", "gpu": "nvenc"}
	var mu sync.Mutex
	claimed := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				job, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, Labels: labels, WorkerID: "w",
					LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(claimed) != len(eligible) {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimed), len(eligible))
	}
	for id, count := range claimed {
		if count != 1 || !eligible[id] {
			t.Fatalf("job %s claimed %d times, eligible %v", id, count, eligible[id])
		}
	}
	stats, err := b.Stats(ctx)
	if err != nil || stats.States[kiq.StatePending] != int64(total-len(eligible)) {
		t.Fatalf("Stats: %+v %v", stats.States, err)
	}
}

func testConcurrentClaims(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	const jobs = 20
	for range jobs {
		enqueue(t, b, newJob("q", t0))
	}
	var mu sync.Mutex
	claimed := map[string]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				job, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(claimed) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(claimed), jobs)
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("job %s claimed %d times", id, count)
		}
	}
}
