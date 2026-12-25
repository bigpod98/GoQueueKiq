package backendtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// whileRunning runs write while readers repeatedly call read, and reports
// the first error of each. Reads overlap the writer from start to end.
func whileRunning(t *testing.T, write func() error, read func() error) {
	t.Helper()
	var done atomic.Bool
	var started, finished sync.WaitGroup
	for range 3 {
		started.Add(1)
		finished.Go(func() {
			for first := true; !done.Load(); first = false {
				err := read()
				if first {
					started.Done()
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	started.Wait()
	err := write()
	done.Store(true)
	finished.Wait()
	if err != nil {
		t.Error(err)
	}
}

// testConcurrentStats moves a fixed population of jobs through every kind of
// unfinished state and back while others read Stats. Each result must count
// every job in exactly one state, with counters from that same instant.
func testConcurrentStats(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	const population, movers, moves = 24, 4, 60
	for range population {
		job := newJob("cycle", t0)
		job.MaxAttempts, job.MaxDeferrals = movers*moves+1, movers*moves
		enqueue(t, b, job)
	}
	move := func(i int) error {
		job, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"cycle"}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("no claimable job during concurrent stats test")
		}
		switch i % 3 {
		case 0:
			_, err = b.Fail(ctx, ref(job), backend.Failure{Error: kiq.JobError{Code: "boom", At: t0}, RetryAt: &t0, Now: t0})
		case 1:
			_, err = b.Defer(ctx, ref(job), deferral(job, t0, t0))
		default:
			if _, err = b.Fail(ctx, ref(job), backend.Failure{Error: kiq.JobError{Code: "boom", At: t0}, Now: t0}); err == nil {
				_, err = b.Retry(ctx, job.ID, t0)
			}
		}
		if err == nil {
			_, err = b.Tick(ctx, backend.Tick{Now: t0})
		}
		return err
	}
	whileRunning(t, func() error {
		errs := make([]error, movers)
		var wg sync.WaitGroup
		for mover := range movers {
			wg.Go(func() {
				for i := 0; i < moves && errs[mover] == nil; i++ {
					errs[mover] = move(i)
				}
			})
		}
		wg.Wait()
		return errors.Join(errs...)
	}, func() error {
		stats, err := b.Stats(ctx)
		if err != nil {
			return err
		}
		var total int64
		for _, count := range stats.States {
			total += count
		}
		// Every attempt here ends as a failure or a refunded deferral.
		if total != population || stats.Processed != stats.Failed || stats.Quarantined != 0 {
			return fmt.Errorf("incoherent Stats: %d jobs, want %d: %+v", total, population, stats)
		}
		return nil
	})
}

// testConcurrentQueues changes two queues in a fixed order while others read
// Queues. Each result must describe one instant: a queue's count, oldest
// job, and pause belong together, and so do the two queues.
func testConcurrentQueues(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	// Unrelated names between the two queues keep their reads apart.
	const fillers = 400
	for i := range fillers {
		if _, err := b.PauseQueue(ctx, fmt.Sprintf("m-filler-%03d", i), t0); err != nil {
			t.Fatal(err)
		}
	}
	// Round i adds job i, waiting i seconds, to "a" and then to "z", and in
	// between renews the pause of "a" to i seconds.
	round := func(i int) error {
		wait := time.Duration(i) * time.Second
		jobs := [2]kiq.Job{newJob("a", t0.Add(-wait)), newJob("z", t0.Add(-wait))}
		if _, _, err := b.Enqueue(ctx, jobs[0]); err != nil {
			return err
		}
		if _, err := b.ResumeQueue(ctx, "a", t0); err != nil {
			return err
		}
		if _, err := b.PauseQueue(ctx, "a", t0.Add(wait)); err != nil {
			return err
		}
		_, _, err := b.Enqueue(ctx, jobs[1])
		return err
	}
	if err := round(1); err != nil {
		t.Fatal(err)
	}
	whileRunning(t, func() error {
		for i := 2; i <= 100; i++ {
			if err := round(i); err != nil {
				return err
			}
		}
		return nil
	}, func() error {
		queues, err := b.Queues(ctx, t0)
		if err != nil {
			return err
		}
		if len(queues) != fillers+2 {
			return fmt.Errorf("Queues listed %d queues, want %d", len(queues), fillers+2)
		}
		first, last := queues[0], queues[len(queues)-1]
		if first.Name != "a" || last.Name != "z" {
			return fmt.Errorf("Queues out of order: %s first, %s last", first.Name, last.Name)
		}
		for _, queue := range []kiq.QueueStats{first, last} {
			if queue.LatencySeconds != float64(queue.Pending) {
				return fmt.Errorf("incoherent queue: pending %d with the oldest job of %v: %+v", queue.Pending, queue.LatencySeconds, queue)
			}
		}
		if ahead := first.Pending - last.Pending; ahead < 0 || ahead > 1 {
			return fmt.Errorf("incoherent queues: %+v and %+v", first, last)
		}
		if first.Paused {
			if ahead := first.Pending - int64(first.PausedAt.Sub(t0)/time.Second); ahead < 0 || ahead > 1 {
				return fmt.Errorf("incoherent pause: %+v since %v", first, first.PausedAt)
			}
		}
		return nil
	})
}
