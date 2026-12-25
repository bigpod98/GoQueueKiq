package redisbackend_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/backendtest"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// open connects to the server in KIQ_TEST_REDIS_URL, which `make
// test-redis` starts in a disposable container, under a fresh prefix whose
// keys are removed afterwards. It also returns a raw client for injecting
// damaged state.
func open(t *testing.T) (*redisbackend.Backend, *redis.Client, string) {
	t.Helper()
	url := os.Getenv("KIQ_TEST_REDIS_URL")
	if url == "" {
		t.Skip("KIQ_TEST_REDIS_URL is not set")
	}
	options, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "{kiqtest-" + kiq.NewToken()[:12] + "}:"
	raw := redis.NewClient(options)
	t.Cleanup(func() {
		ctx := context.Background()
		keys, _ := raw.Keys(ctx, prefix+"*").Result()
		if len(keys) > 0 {
			raw.Del(ctx, keys...)
		}
		_ = raw.Close()
	})
	return redisbackend.New(redis.NewClient(options), redisbackend.Options{Prefix: prefix}), raw, prefix
}

func TestConformance(t *testing.T) {
	backendtest.Run(t, func(t *testing.T) backend.Backend {
		b, _, _ := open(t)
		return b
	})
}

var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func newJob(queue, key string, runAt time.Time) kiq.Job {
	state := kiq.StatePending
	if runAt.After(t0) {
		state = kiq.StateScheduled
	}
	return kiq.Job{
		ID: kiq.NewID(t0), Queue: queue, Type: "test.job", Args: json.RawMessage(`{}`), UniqueKey: key, State: state,
		MaxAttempts: 3, MaxDeferrals: 3, CreatedAt: t0, RunAt: runAt,
	}
}

func enqueue(t *testing.T, b backend.Backend, job kiq.Job) kiq.Job {
	t.Helper()
	stored, created, err := b.Enqueue(context.Background(), job)
	if err != nil || !created {
		t.Fatalf("Enqueue: created %v, %v", created, err)
	}
	return stored
}

func claim(t *testing.T, b backend.Backend, queue string, at time.Time) kiq.Job {
	t.Helper()
	job, ok, err := b.Claim(context.Background(), backend.Claim{
		Queues: []string{queue}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: at, Deadline: at.Add(time.Minute),
	})
	if err != nil || !ok {
		t.Fatalf("Claim %s: %v %v", queue, ok, err)
	}
	return job
}

func ref(job kiq.Job) backend.LeaseRef {
	return backend.LeaseRef{JobID: job.ID, LeaseID: job.LeaseID, WorkerID: job.WorkerID}
}

func wantState(t *testing.T, b backend.Backend, id string, state kiq.State) {
	t.Helper()
	job, err := b.Get(context.Background(), id)
	if err != nil || job.State != state {
		t.Fatalf("job %s: %q %v, want %q", id, job.State, err, state)
	}
}

// TestOrphanedIndexes injects index entries whose job hash is missing, as
// out-of-band deletion or eviction would leave, and checks that claims and
// maintenance remove them and still process valid jobs.
func TestOrphanedIndexes(t *testing.T) {
	b, raw, prefix := open(t)
	ctx := context.Background()
	due := t0.Add(time.Minute)

	pending := enqueue(t, b, newJob("claim", "", t0))
	scheduled := enqueue(t, b, newJob("q", "", due))
	retrying := enqueue(t, b, newJob("retry", "", t0))
	lease := claim(t, b, "retry", t0)
	if _, err := b.Fail(ctx, ref(lease), backend.Failure{Error: kiq.JobError{Code: "boom"}, RetryAt: &due, Now: t0}); err != nil {
		t.Fatal(err)
	}
	deferred := enqueue(t, b, newJob("defer", "", t0))
	lease = claim(t, b, "defer", t0)
	if _, err := b.Defer(ctx, ref(lease), backend.Deferral{Reason: kiq.Deferral{Code: "busy"}, RunAt: due, Now: t0}); err != nil {
		t.Fatal(err)
	}
	active := enqueue(t, b, newJob("active", "", t0))
	claim(t, b, "active", t0)
	completed := enqueue(t, b, newJob("done", "", t0))
	if err := b.Complete(ctx, ref(claim(t, b, "done", t0)), t0); err != nil {
		t.Fatal(err)
	}

	// Orphans score before the valid jobs, so they are reached first.
	early := float64(t0.Add(-time.Hour).UnixMilli())
	orphans := map[string]string{
		"state:scheduled": "ghost-scheduled", "state:retrying": "ghost-retrying", "state:deferred": "ghost-deferred",
		"state:active": "ghost-active", "queue:claim": "ghost-pending",
	}
	for index, id := range orphans {
		raw.ZAdd(ctx, prefix+index, redis.Z{Score: early, Member: id})
	}
	raw.ZAdd(ctx, prefix+"state:pending", redis.Z{Score: early, Member: "ghost-pending"})
	// Pending claims now visit requirement heads. Reproduce a missing hash in
	// the full layout, including its requirement set and head indexes.
	ghostHead := fmt.Sprintf("1%016d:ghost-pending:-", int64(early))
	raw.ZAdd(ctx, prefix+"ready:-:claim", redis.Z{Score: early, Member: "ghost-pending"})
	raw.ZAdd(ctx, prefix+"heads:claim", redis.Z{Score: 0, Member: ghostHead})
	// A stale entry for a job that exists in another state.
	raw.ZAdd(ctx, prefix+"state:active", redis.Z{Score: early, Member: completed.ID})

	got := claim(t, b, "claim", t0)
	if got.ID != pending.ID {
		t.Fatalf("claimed %s, want %s", got.ID, pending.ID)
	}
	if err := b.Complete(ctx, ref(got), t0); err != nil {
		t.Fatal(err)
	}
	result, err := b.Tick(ctx, backend.Tick{Now: due})
	if err != nil {
		t.Fatalf("Tick with orphaned entries: %v", err)
	}
	if result.Promoted != 3 || result.Expired != 1 {
		t.Fatalf("Tick: %+v", result)
	}
	for _, id := range []string{scheduled.ID, retrying.ID, deferred.ID, active.ID} {
		wantState(t, b, id, kiq.StatePending)
	}
	wantState(t, b, completed.ID, kiq.StateCompleted)
	for index, id := range orphans {
		if err := raw.ZScore(ctx, prefix+index, id).Err(); !errors.Is(err, redis.Nil) {
			t.Fatalf("orphan %s still in %s: %v", id, index, err)
		}
		if n := raw.Exists(ctx, prefix+"job:"+id).Val(); n != 0 {
			t.Fatalf("orphan %s gained a job hash", id)
		}
	}
	if err := raw.ZScore(ctx, prefix+"state:pending", "ghost-pending").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("orphan still pending: %v", err)
	}
	if err := raw.ZScore(ctx, prefix+"ready:-:claim", "ghost-pending").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("orphan still ready: %v", err)
	}
	if err := raw.ZScore(ctx, prefix+"heads:claim", ghostHead).Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("orphan head retained: %v", err)
	}
	if err := raw.ZScore(ctx, prefix+"state:active", completed.ID).Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("stale active entry kept: %v", err)
	}
	stats, err := b.Stats(ctx)
	if err != nil || stats.Processed != 4 || stats.Failed != 2 {
		t.Fatalf("orphans changed the counters: %+v %v", stats, err)
	}
}

// TestOrphanDoesNotStall checks that a tick whose whole budget is spent on
// orphans still lets the next tick reach valid jobs.
func TestOrphanDoesNotStall(t *testing.T) {
	b, raw, prefix := open(t)
	ctx := context.Background()
	due := t0.Add(time.Minute)
	scheduled := enqueue(t, b, newJob("q", "", due))
	raw.ZAdd(ctx, prefix+"state:scheduled", redis.Z{Score: float64(t0.UnixMilli()), Member: "ghost"})
	for _, want := range []int{0, 1} {
		result, err := b.Tick(ctx, backend.Tick{Now: due, Limit: 1})
		if err != nil || result.Promoted != want {
			t.Fatalf("Tick: %+v %v, want %d promoted", result, err, want)
		}
	}
	wantState(t, b, scheduled.ID, kiq.StatePending)
}

func TestPruneStaleTerminalIndexes(t *testing.T) {
	for _, indexed := range []kiq.State{kiq.StateCompleted, kiq.StateCancelled, kiq.StateDead} {
		for _, actual := range []kiq.State{
			kiq.StatePending, kiq.StateActive, kiq.StateScheduled, kiq.StateRetrying,
			kiq.StateDeferred, kiq.StateCompleted, kiq.StateCancelled, kiq.StateDead,
		} {
			if actual == indexed {
				continue
			}
			t.Run(string(indexed)+"/"+string(actual), func(t *testing.T) {
				b, raw, prefix := open(t)
				t.Cleanup(func() { _ = b.Close() })
				ctx := context.Background()
				later := t0.Add(10 * time.Second)
				due := t0.Add(time.Hour)
				job := newJob("q", "unique", t0)
				if actual == kiq.StateScheduled {
					job = newJob("q", "unique", due)
				}
				enqueue(t, b, job)
				switch actual {
				case kiq.StateActive:
					claim(t, b, "q", t0)
				case kiq.StateRetrying, kiq.StateDead:
					lease := claim(t, b, "q", t0)
					var retryAt *time.Time
					if actual == kiq.StateRetrying {
						retryAt = &due
					}
					if _, err := b.Fail(ctx, ref(lease), backend.Failure{Error: kiq.JobError{Code: "boom"}, RetryAt: retryAt, Now: later}); err != nil {
						t.Fatal(err)
					}
				case kiq.StateDeferred:
					lease := claim(t, b, "q", t0)
					if _, err := b.Defer(ctx, ref(lease), backend.Deferral{Reason: kiq.Deferral{Code: "busy"}, RunAt: due, Now: later}); err != nil {
						t.Fatal(err)
					}
				case kiq.StateCompleted:
					if err := b.Complete(ctx, ref(claim(t, b, "q", t0)), later); err != nil {
						t.Fatal(err)
					}
				case kiq.StateCancelled:
					if _, err := b.Cancel(ctx, job.ID, later); err != nil {
						t.Fatal(err)
					}
				}
				wantState(t, b, job.ID, actual)
				before, err := raw.HGetAll(ctx, prefix+"job:"+job.ID).Result()
				if err != nil {
					t.Fatal(err)
				}
				queueIndex := "qstate:" + string(actual) + ":q"
				if actual == kiq.StatePending {
					queueIndex = "queue:q"
				}
				indexes := []string{"state:" + string(actual), queueIndex}
				scores := make([]float64, len(indexes))
				for i, index := range indexes {
					scores[i], err = raw.ZScore(ctx, prefix+index, job.ID).Result()
					if err != nil {
						t.Fatal(err)
					}
				}
				staleIndex := prefix + "state:" + string(indexed)
				if err := raw.ZAdd(ctx, staleIndex, redis.Z{Score: float64(t0.UnixMilli()), Member: job.ID}).Err(); err != nil {
					t.Fatal(err)
				}
				cutoff := t0.Add(time.Second)
				result, err := b.Tick(ctx, backend.Tick{Now: later, CompletedBefore: cutoff, DeadBefore: cutoff})
				if err != nil || result != (backend.TickResult{}) {
					t.Fatalf("Tick with stale %s entry: %+v %v", indexed, result, err)
				}
				after, err := raw.HGetAll(ctx, prefix+"job:"+job.ID).Result()
				if err != nil || !maps.Equal(before, after) {
					t.Fatalf("job hash changed: before %+v, after %+v, error %v", before, after, err)
				}
				for i, index := range indexes {
					score, err := raw.ZScore(ctx, prefix+index, job.ID).Result()
					if err != nil || score != scores[i] {
						t.Fatalf("real index %s changed: score %v, error %v", index, score, err)
					}
				}
				if err := raw.ZScore(ctx, staleIndex, job.ID).Err(); !errors.Is(err, redis.Nil) {
					t.Fatalf("stale terminal entry retained: %v", err)
				}
				if actual == kiq.StatePending {
					if got := claim(t, b, "q", later); got.ID != job.ID {
						t.Fatalf("pending job no longer claimable: got %s, want %s", got.ID, job.ID)
					}
				}
			})
		}
	}
}

func TestPruneOrphanedTerminalIndexes(t *testing.T) {
	for _, state := range []kiq.State{kiq.StateCompleted, kiq.StateCancelled, kiq.StateDead} {
		t.Run(string(state), func(t *testing.T) {
			b, raw, prefix := open(t)
			t.Cleanup(func() { _ = b.Close() })
			ctx := context.Background()
			job := enqueue(t, b, newJob("q", "", t0))
			switch state {
			case kiq.StateCompleted:
				if err := b.Complete(ctx, ref(claim(t, b, "q", t0)), t0); err != nil {
					t.Fatal(err)
				}
			case kiq.StateCancelled:
				if _, err := b.Cancel(ctx, job.ID, t0); err != nil {
					t.Fatal(err)
				}
			case kiq.StateDead:
				if _, err := b.Fail(ctx, ref(claim(t, b, "q", t0)), backend.Failure{Now: t0}); err != nil {
					t.Fatal(err)
				}
			}
			index := prefix + "state:" + string(state)
			if err := raw.ZAdd(ctx, index, redis.Z{Score: float64(t0.Add(-time.Hour).UnixMilli()), Member: "ghost"}).Err(); err != nil {
				t.Fatal(err)
			}
			cutoff := t0.Add(time.Second)
			for _, pruned := range []int{0, 1} {
				result, err := b.Tick(ctx, backend.Tick{Now: cutoff, CompletedBefore: cutoff, DeadBefore: cutoff, Limit: 1})
				if err != nil || result != (backend.TickResult{Pruned: pruned}) {
					t.Fatalf("Tick: %+v %v, want %d pruned", result, err, pruned)
				}
				if pruned == 0 {
					wantState(t, b, job.ID, state)
				}
			}
			if err := raw.ZScore(ctx, index, "ghost").Err(); !errors.Is(err, redis.Nil) {
				t.Fatalf("orphan entry retained: %v", err)
			}
			if _, err := b.Get(ctx, job.ID); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("valid terminal job retained: %v", err)
			}
			for _, key := range []string{index, prefix + "qstate:" + string(state) + ":q"} {
				if err := raw.ZScore(ctx, key, job.ID).Err(); !errors.Is(err, redis.Nil) {
					t.Fatalf("pruned job still indexed in %s: %v", key, err)
				}
			}
		})
	}
}

// TestStaleUniqueMapping injects unique-key mappings to missing, finished,
// and differently keyed jobs; lookups ignore them and writers replace them.
func TestStaleUniqueMapping(t *testing.T) {
	b, raw, prefix := open(t)
	ctx := context.Background()
	finished := enqueue(t, b, newJob("q", "finished", t0))
	if err := b.Complete(ctx, ref(claim(t, b, "q", t0)), t0); err != nil {
		t.Fatal(err)
	}
	other := enqueue(t, b, newJob("q", "other", t0))
	stale := map[string]string{"missing": "ghost", "finished": finished.ID, "unrelated": other.ID}
	for key, id := range stale {
		raw.Set(ctx, prefix+"unique:"+key, id, 0)
		if job, err := b.GetByUniqueKey(ctx, key); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("lookup %q returned %s %q: %v", key, job.ID, job.State, err)
		}
		created := enqueue(t, b, newJob("q", key, t0.Add(time.Hour)))
		if held, err := b.GetByUniqueKey(ctx, key); err != nil || held.ID != created.ID {
			t.Fatalf("lookup %q after enqueue: %s %v", key, held.ID, err)
		}
	}
	if held, err := b.GetByUniqueKey(ctx, "other"); err != nil || held.ID != other.ID {
		t.Fatalf("lookup other: %s %v", held.ID, err)
	}

	cancelled := enqueue(t, b, newJob("q", "retried", t0.Add(time.Hour)))
	if _, err := b.Cancel(ctx, cancelled.ID, t0); err != nil {
		t.Fatal(err)
	}
	raw.Set(ctx, prefix+"unique:retried", "ghost", 0)
	if job, err := b.Retry(ctx, cancelled.ID, t0); err != nil || job.State != kiq.StatePending {
		t.Fatalf("Retry over a stale mapping: %+v %v", job, err)
	}
	if held, err := b.GetByUniqueKey(ctx, "retried"); err != nil || held.ID != cancelled.ID {
		t.Fatalf("retried job does not hold its key: %s %v", held.ID, err)
	}
}

// TestPauseSharedAndDurable pauses a queue through one backend and checks
// that another backend on the same prefix, and backends opened afterwards
// as a restarted kiqd would, observe it; the pause lives under the prefix.
func TestPauseSharedAndDurable(t *testing.T) {
	first, raw, prefix := open(t)
	ctx := context.Background()
	options, err := redis.ParseURL(os.Getenv("KIQ_TEST_REDIS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	reopen := func() *redisbackend.Backend {
		b := redisbackend.New(redis.NewClient(options), redisbackend.Options{Prefix: prefix})
		t.Cleanup(func() { _ = b.Close() })
		return b
	}
	second := reopen()
	pending := enqueue(t, first, newJob("maint", "", t0))
	other := enqueue(t, first, newJob("other", "", t0))
	if _, err := first.PauseQueue(ctx, "maint", t0); err != nil {
		t.Fatal(err)
	}
	job, ok, err := second.Claim(ctx, backend.Claim{Queues: []string{"maint", "other"}, WorkerID: "w",
		LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
	if err != nil || !ok || job.ID != other.ID {
		t.Fatalf("second backend claimed %q %v %v, want %s", job.ID, ok, err, other.ID)
	}
	if at := raw.HGet(ctx, prefix+"paused", "maint").Val(); at != fmt.Sprint(t0.UnixMilli()) {
		t.Fatalf("pause record %q", at)
	}
	_ = first.Close()
	_ = second.Close()

	restarted := reopen()
	stats, err := restarted.Queue(ctx, "maint", t0)
	if err != nil || !stats.Paused || stats.PausedAt == nil || !stats.PausedAt.Equal(t0) || stats.Pending != 1 {
		t.Fatalf("Queue after restart: %+v %v", stats, err)
	}
	if _, ok, err := restarted.Claim(ctx, backend.Claim{Queues: []string{"maint"}, WorkerID: "w",
		LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)}); ok || err != nil {
		t.Fatalf("claimed from a paused queue after restart: %v %v", ok, err)
	}
	if _, err := restarted.ResumeQueue(ctx, "maint", t0); err != nil {
		t.Fatal(err)
	}
	if got := claim(t, reopen(), "maint", t0); got.ID != pending.ID {
		t.Fatalf("claimed %s after resume, want %s", got.ID, pending.ID)
	}
	if n := raw.HLen(ctx, prefix+"paused").Val(); n != 0 {
		t.Fatalf("resume left %d pause records", n)
	}
}
