package backendtest

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testEnqueueGet(t *testing.T, b backend.Backend) {
	job := newJob("q", t0)
	job.UniqueKey = "key with spaces/ünïcode"
	job.Requires = map[string]string{"gpu": "nvenc"}
	job.TimeoutSeconds = 30
	enqueue(t, b, job)
	got := get(t, b, job.ID)
	if got.Queue != "q" || got.Type != "test.job" || string(got.Args) != `{"n":1}` || got.UniqueKey != job.UniqueKey ||
		!maps.Equal(got.Requires, job.Requires) || got.State != kiq.StatePending || got.MaxAttempts != 3 ||
		got.TimeoutSeconds != 30 || !got.CreatedAt.Equal(t0) || !got.RunAt.Equal(t0) || got.Attempt != 0 {
		t.Fatalf("stored job differs: %+v", got)
	}
	_, err := b.Get(context.Background(), "missing")
	wantErr(t, err, backend.ErrNotFound)
}

func testUniqueKey(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	first := newJob("q", t0)
	first.UniqueKey = "k"
	enqueue(t, b, first)
	second := newJob("q", t0)
	second.UniqueKey = "k"
	existing, created, err := b.Enqueue(ctx, second)
	if err != nil || created || existing.ID != first.ID {
		t.Fatalf("duplicate enqueue: %v %v %v", existing.ID, created, err)
	}
	if _, err := b.Get(ctx, second.ID); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("duplicate was stored: %v", err)
	}
	held, err := b.GetByUniqueKey(ctx, "k")
	if err != nil || held.ID != first.ID {
		t.Fatalf("GetByUniqueKey: %v %v", held.ID, err)
	}
	claimed := mustClaim(t, b, t0, "q")
	if err := b.Complete(ctx, ref(claimed), t0); err != nil {
		t.Fatal(err)
	}
	_, err = b.GetByUniqueKey(ctx, "k")
	wantErr(t, err, backend.ErrNotFound)
	second.ID = kiq.NewID(t0) // A fresh enqueue needs a fresh operation ID.
	enqueue(t, b, second)
}

// testUniqueLookupRace checks that a lookup racing with a holder finishing
// never returns a finished job or one holding another key.
func testUniqueLookupRace(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	const key = "race"
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				job, err := b.GetByUniqueKey(ctx, key)
				if errors.Is(err, backend.ErrNotFound) {
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				if job.State.Terminal() || job.UniqueKey != key {
					t.Errorf("lookup returned %s in state %q with key %q", job.ID, job.State, job.UniqueKey)
					return
				}
			}
		})
	}
	for i := range 150 {
		job := newJob("race", t0)
		job.UniqueKey = key
		enqueue(t, b, job)
		switch i % 3 {
		case 0:
			if _, err := b.Cancel(ctx, job.ID, t0); err != nil {
				t.Fatal(err)
			}
		case 1:
			fail(t, b, mustClaim(t, b, t0, "race"), t0, nil)
		default:
			if err := b.Complete(ctx, ref(mustClaim(t, b, t0, "race")), t0); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(done)
	wg.Wait()
}

// testUniqueKeyCancel checks that an active job keeps its unique key while
// its cancellation is only requested, and releases it once cancelled.
func testUniqueKeyCancel(t *testing.T, b backend.Backend) {
	ctx := context.Background()
	for _, ending := range []string{"report", "expiry"} {
		job := newJob("q", t0)
		job.UniqueKey = "cancel-active"
		enqueue(t, b, job)
		active := mustClaim(t, b, t0, "q")
		if got, err := b.Cancel(ctx, job.ID, t0); err != nil || got.State != kiq.StateActive || !got.CancelRequested {
			t.Fatalf("Cancel: %+v %v", got, err)
		}
		if held, err := b.GetByUniqueKey(ctx, job.UniqueKey); err != nil || held.ID != job.ID {
			t.Fatalf("job being cancelled released its key: %v %v", held.ID, err)
		}
		replacement := newJob("q", t0)
		replacement.UniqueKey = job.UniqueKey
		existing, created, err := b.Enqueue(ctx, replacement)
		if err != nil || created || existing.ID != job.ID || existing.State != kiq.StateActive {
			t.Fatalf("enqueue while cancellation is requested: %v %v %v", existing.ID, created, err)
		}
		if ending == "report" {
			fail(t, b, active, t0, nil)
		} else if _, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
		wantState(t, b, job.ID, kiq.StateCancelled)
		_, err = b.GetByUniqueKey(ctx, job.UniqueKey)
		wantErr(t, err, backend.ErrNotFound)
		replacement = newJob("q", t0.Add(time.Hour))
		replacement.UniqueKey = job.UniqueKey
		created2 := enqueue(t, b, replacement)
		if _, err := b.Cancel(ctx, created2.ID, t0); err != nil {
			t.Fatal(err)
		}
	}
}
