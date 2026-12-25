package redisbackend

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// repeatScript runs every call of one script twice and reports the second
// reply, as when a connection breaks after Redis applied a call and go-redis
// sends the same arguments again.
type repeatScript struct {
	afterClaim
	repeated int
}

func (r *repeatScript) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if args := cmd.Args(); err == nil && len(args) > 1 && fmt.Sprint(args[1]) == r.hash {
			r.repeated++
			return next(ctx, cmd)
		}
		return err
	}
}

func headMember(at time.Time, id, sig string) string {
	stamp := at.UnixMilli()
	if stamp < 0 {
		return fmt.Sprintf("0%016d:%s:%s", 9007199254740991+stamp, id, sig)
	}
	return fmt.Sprintf("1%016d:%s:%s", stamp, id, sig)
}

func claimBudgetOf(t *testing.T, budget int) {
	t.Helper()
	saved := claimBudget
	claimBudget = budget
	t.Cleanup(func() { claimBudget = saved })
}

// A requirement set can be represented by a stale or damaged head although
// its oldest job sorts before heads the claim already inspected. Repairing
// that head must move the claim back to the exposed job, across script calls
// and lost replies, rather than lease a newer one.
func TestClaimRewindsToExposedJob(t *testing.T) {
	gpu, linux := map[string]string{"gpu": "nvenc"}, map[string]string{"os": "linux"}
	labels := map[string]string{"gpu": "nvenc", "os": "linux"}
	sig := sha1hex(`{"gpu":"nvenc"}`)
	for _, budget := range []int{1, 2, 200} {
		for _, damage := range []string{"missing", "misplaced", "cancelled", "quarantined"} {
			for _, order := range []string{"earlier", "tied", "stale-chain"} {
				for _, lostReplies := range []bool{false, true} {
					t.Run(fmt.Sprintf("budget=%d/%s/%s/lost=%v", budget, damage, order, lostReplies), func(t *testing.T) {
						b, c, prefix := open(t)
						ctx := t.Context()
						claimBudgetOf(t, budget)

						// Two incompatible heads move the cursor past the hidden job.
						for i, at := range []int64{-5000, -3000} {
							blocker := job("q", time.UnixMilli(at), map[string]string{"host": fmt.Sprint(i)})
							blocker.ID = "m-blocker-" + fmt.Sprint(i)
							mustEnqueue(t, b, blocker)
						}
						hidden := job("q", time.UnixMilli(-4000), gpu)
						hidden.ID = "a-hidden"
						if order == "tied" {
							// The same time as the cursor, but a smaller ID.
							hidden.RunAt = time.UnixMilli(-3000)
						}
						var damaged []kiq.Job
						if order == "stale-chain" {
							// The first job exposed is unusable too.
							damaged = append(damaged, job("q", time.UnixMilli(-4500), gpu))
						}
						damaged = append(damaged, job("q", time.UnixMilli(-2000), gpu))
						other := mustEnqueue(t, b, job("q", time.UnixMilli(-1000), linux))
						mustEnqueue(t, b, hidden)
						for _, j := range damaged {
							mustEnqueue(t, b, j)
						}
						claimWith(t, b, nil, "empty") // load the script

						for _, j := range damaged {
							key := prefix + "job:" + j.ID
							switch damage {
							case "missing":
								b.client.Del(ctx, key)
							case "misplaced":
								// Provenance does not lead to the inspected entries.
								b.client.Del(ctx, key)
								b.client.HSet(ctx, prefix+"indexmeta:"+j.ID, "queue", "elsewhere", "sig", "-")
							case "cancelled":
								b.client.HSet(ctx, key, "state", "cancelled")
							case "quarantined":
								b.client.HDel(ctx, key, "maxAttempts")
							}
						}
						// Represent the set by its last job alone, hiding the older ones.
						last := damaged[len(damaged)-1]
						heads, err := b.client.ZRange(ctx, prefix+"heads:q", 0, -1).Result()
						if err != nil {
							t.Fatal(err)
						}
						for _, h := range heads {
							if strings.HasSuffix(h, ":"+sig) {
								b.client.ZRem(ctx, prefix+"heads:q", h)
							}
						}
						if err := b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: headMember(last.RunAt, last.ID, sig)}).Err(); err != nil {
							t.Fatal(err)
						}

						hook := &repeatScript{afterClaim: afterClaim{hash: b.scripts["claim"].Hash()}}
						if lostReplies {
							b.client.(*redis.Client).AddHook(hook)
						}
						c.reset()
						request := backend.Claim{Queues: []string{"q"}, Labels: labels, WorkerID: "w", LeaseID: kiq.NewToken(),
							Now: t0, Deadline: t0.Add(time.Minute)}
						got, ok, err := b.Claim(ctx, request)
						if err != nil || !ok || got.ID != hidden.ID || got.Attempt != 1 {
							t.Fatalf("claimed %q %v %v, want the exposed job %s", got.ID, ok, err, hidden.ID)
						}
						calls := c.scripts[b.scripts["claim"].Hash()]
						// Blockers, damaged heads, the hidden job, and the blockers
						// passed again after each rewind.
						if inspections := 3 + 3*len(damaged); calls > inspections || budget <= 2 && calls < 2 {
							t.Fatalf("claim ran %d scripts at budget %d", calls, budget)
						}
						if lostReplies && hook.repeated != calls {
							t.Fatalf("repeated %d of %d calls", hook.repeated, calls)
						}
						if again, ok, err := b.Claim(ctx, request); err != nil || !ok || again.ID != got.ID || again.Attempt != 1 {
							t.Fatalf("claim replay: %+v %v %v", again, ok, err)
						}
						if got, ok := claimWith(t, b, labels, "q"); !ok || got.ID != other.ID {
							t.Fatalf("second claim got %q %v, want %s", got.ID, ok, other.ID)
						}
						if got, ok := claimWith(t, b, labels, "q"); ok {
							t.Fatalf("claimed unusable job %+v", got)
						}
						stats, err := b.Queue(ctx, "q", time.UnixMilli(0))
						if err != nil || stats.Pending != 2 || stats.LatencySeconds != 5 {
							t.Fatalf("queue after repair: %+v %v, want the 2 blockers", stats, err)
						}
					})
				}
			}
		}
	}
}

// An exposed job that the worker cannot run must not stop the claim: it walks
// on from there, passing the cursor at which it was sent back once more.
func TestClaimPassesExposedIncompatibleJob(t *testing.T) {
	sig := sha1hex(`{"gpu":"nvenc"}`)
	for i := range 6 {
		budget, lostReplies := []int{1, 2, 200}[i/2], i%2 == 1
		t.Run(fmt.Sprintf("budget=%d/lost=%v", budget, lostReplies), func(t *testing.T) {
			b, c, prefix := open(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			claimBudgetOf(t, budget)
			gpu := map[string]string{"gpu": "nvenc"}
			hidden := mustEnqueue(t, b, job("q", time.UnixMilli(-4000), gpu))
			mustEnqueue(t, b, job("q", time.UnixMilli(-3000), map[string]string{"host": "other"}))
			gone := mustEnqueue(t, b, job("q", time.UnixMilli(-2000), gpu))
			want := mustEnqueue(t, b, job("q", time.UnixMilli(-1000), nil))
			claimWith(t, b, nil, "empty")
			b.client.Del(ctx, prefix+"job:"+gone.ID)
			b.client.ZRem(ctx, prefix+"heads:q", headMember(hidden.RunAt, hidden.ID, sig))
			b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: headMember(gone.RunAt, gone.ID, sig)})
			if lostReplies {
				b.client.(*redis.Client).AddHook(&repeatScript{afterClaim: afterClaim{hash: b.scripts["claim"].Hash()}})
			}
			c.reset()
			got, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: "lease", Now: t0, Deadline: t0.Add(time.Minute)})
			if err != nil || !ok || got.ID != want.ID {
				t.Fatalf("claimed %q %v %v, want %s", got.ID, ok, err, want.ID)
			}
			// The blocker, the stale head, the exposed job, the blocker again,
			// and the match.
			if calls := c.scripts[b.scripts["claim"].Hash()]; calls > 5 {
				t.Fatalf("claim ran %d scripts", calls)
			}
		})
	}
}

// The exposed job may itself need its large args checked in Go. The rewound
// position must survive that round trip too.
func TestClaimRewindsToLargeLegacyJob(t *testing.T) {
	for i := range 6 {
		budget, lostReplies := []int{1, 2, 200}[i/2], i%2 == 1
		t.Run(fmt.Sprintf("budget=%d/lost=%v", budget, lostReplies), func(t *testing.T) {
			b, _, prefix := open(t)
			ctx := t.Context()
			claimBudgetOf(t, budget)
			gpu := map[string]string{"gpu": "nvenc"}
			sig := sha1hex(`{"gpu":"nvenc"}`)
			mustEnqueue(t, b, job("q", time.UnixMilli(-3000), map[string]string{"host": "other"}))
			hidden := job("q", time.UnixMilli(-4000), gpu)
			hidden.Args = stringArgs(80 << 10)
			mustEnqueue(t, b, hidden)
			gone := mustEnqueue(t, b, job("q", time.UnixMilli(-2000), gpu))
			mustEnqueue(t, b, job("q", time.UnixMilli(-1000), nil))
			claimWith(t, b, nil, "empty")
			b.client.HDel(ctx, prefix+"job:"+hidden.ID, "argsSHA1")
			b.client.Del(ctx, prefix+"job:"+gone.ID)
			b.client.ZRem(ctx, prefix+"heads:q", headMember(hidden.RunAt, hidden.ID, sig))
			b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: headMember(gone.RunAt, gone.ID, sig)})
			if lostReplies {
				b.client.(*redis.Client).AddHook(&repeatScript{afterClaim: afterClaim{hash: b.scripts["claim"].Hash()}})
			}
			if got, ok := claimWith(t, b, gpu, "q"); !ok || got.ID != hidden.ID {
				t.Fatalf("claimed %q %v, want %s", got.ID, ok, hidden.ID)
			}
		})
	}
}

// memberships lists every index that holds id, without the prefix.
func memberships(t *testing.T, b *Backend, id string) []string {
	t.Helper()
	ctx := t.Context()
	var found []string
	for _, pattern := range []string{"state:*", "queue:*", "qstate:*", "ready:*", "heads:*"} {
		keys, err := b.client.Keys(ctx, b.prefix+pattern).Result()
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range keys {
			members, err := b.client.ZRange(ctx, key, 0, -1).Result()
			if err != nil {
				t.Fatal(err)
			}
			for _, member := range members {
				if member == id || strings.Contains(member, ":"+id+":") {
					found = append(found, strings.TrimPrefix(key, b.prefix))
				}
			}
		}
	}
	slices.Sort(found)
	return found
}

// addMemberships injects a job into every index of one state, as an
// interrupted restore or manual edit could leave.
func addMemberships(t *testing.T, b *Backend, state kiq.State, j kiq.Job, sig string, at time.Time) {
	t.Helper()
	ctx := t.Context()
	pipe := b.client.Pipeline()
	entry := redis.Z{Score: float64(at.UnixMilli()), Member: j.ID}
	pipe.ZAdd(ctx, b.prefix+"state:"+string(state), entry)
	pipe.ZAdd(ctx, b.queueIndex(state, j.Queue), entry)
	if state == kiq.StatePending {
		pipe.ZAdd(ctx, b.prefix+"ready:"+sig+":"+j.Queue, entry)
		pipe.ZAdd(ctx, b.prefix+"heads:"+j.Queue, redis.Z{Member: headMember(at, j.ID, sig)})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
}

// moveTo brings a pending job of queue q into a state through the API.
func moveTo(t *testing.T, b *Backend, j kiq.Job, state kiq.State) {
	t.Helper()
	ctx := t.Context()
	later := t0.Add(24 * time.Hour)
	if state == kiq.StatePending || state == kiq.StateScheduled {
		return
	}
	if state == kiq.StateCancelled {
		if _, err := b.Cancel(ctx, j.ID, later); err != nil {
			t.Fatal(err)
		}
		return
	}
	leased, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{j.Queue}, Labels: j.Requires, WorkerID: "w",
		LeaseID: kiq.NewToken(), Now: t0, Deadline: later})
	if err != nil || !ok || leased.ID != j.ID {
		t.Fatalf("seed claim: %q %v %v", leased.ID, ok, err)
	}
	ref := backend.LeaseRef{JobID: leased.ID, LeaseID: leased.LeaseID, WorkerID: leased.WorkerID}
	finished := later.Add(-time.Second) // before the lease deadline
	switch state {
	case kiq.StateRetrying:
		_, err = b.Fail(ctx, ref, backend.Failure{Now: t0, RetryAt: &later, Error: kiq.JobError{Code: "boom"}})
	case kiq.StateDeferred:
		_, err = b.Defer(ctx, ref, backend.Deferral{Now: t0, RunAt: later, Reason: kiq.Deferral{Code: "busy"}})
	case kiq.StateCompleted:
		err = b.Complete(ctx, ref, finished)
	case kiq.StateDead:
		_, err = b.Fail(ctx, ref, backend.Failure{Now: finished, Error: kiq.JobError{Code: "boom"}})
	}
	if err != nil {
		t.Fatal(err)
	}
}

// Whichever index leads a claim or tick to a stale entry, the repair removes
// every membership that does not match the job's actual state. The indexes of
// its actual state, its hash, and the lifetime counters stay as they were.
func TestStaleMembershipsRepaired(t *testing.T) {
	requires := map[string]string{"gpu": "nvenc"}
	sig := sha1hex(`{"gpu":"nvenc"}`)
	early := t0.Add(-time.Hour)
	for _, stale := range kiq.States {
		for _, actual := range append([]kiq.State{"missing"}, kiq.States...) {
			if actual == stale {
				continue
			}
			t.Run(string(stale)+"/"+string(actual), func(t *testing.T) {
				b, _, prefix := open(t)
				ctx := t.Context()
				target := job("q", t0, requires)
				if actual == kiq.StateScheduled {
					target.State, target.RunAt = kiq.StateScheduled, t0.Add(24*time.Hour)
				}
				mustEnqueue(t, b, target)
				if actual == "missing" {
					b.client.Del(ctx, prefix+"job:"+target.ID)
					b.client.Del(ctx, prefix+"state:pending", prefix+"queue:q", prefix+"heads:q", prefix+"ready:"+sig+":q")
				} else {
					moveTo(t, b, target, actual)
				}
				want := memberships(t, b, target.ID)
				hash := b.client.HGetAll(ctx, prefix+"job:"+target.ID).Val()
				before, err := b.Stats(ctx)
				if err != nil {
					t.Fatal(err)
				}
				addMemberships(t, b, stale, target, sig, early)
				if actual != kiq.StatePending {
					// Twins in indexes this operation does not read. Their run
					// times are later, so nothing else would reach them today.
					for _, twin := range []kiq.State{kiq.StatePending, kiq.StateScheduled, kiq.StateCompleted} {
						if twin != actual && twin != stale {
							addMemberships(t, b, twin, target, sig, t0.Add(time.Hour))
						}
					}
				}

				if stale == kiq.StatePending {
					if got, ok := claimWith(t, b, requires, "q"); ok {
						t.Fatalf("claimed stale entry %+v", got)
					}
				} else {
					result, err := b.Tick(ctx, backend.Tick{Now: t0, CompletedBefore: t0, DeadBefore: t0})
					if err != nil || result != (backend.TickResult{}) {
						t.Fatalf("tick counted a stale entry: %+v %v", result, err)
					}
				}

				if got := memberships(t, b, target.ID); !slices.Equal(got, want) {
					t.Fatalf("indexes after repair: %v, want %v", got, want)
				}
				if got := b.client.HGetAll(ctx, prefix+"job:"+target.ID).Val(); !maps.Equal(got, hash) {
					t.Fatalf("repair changed the job: %v, want %v", got, hash)
				}
				if exists := b.client.Exists(ctx, prefix+"indexmeta:"+target.ID).Val() == 1; exists != (actual != "missing") {
					t.Fatalf("index provenance kept: %v", exists)
				}
				after, err := b.Stats(ctx)
				if err != nil || !maps.Equal(after.States, before.States) || after.Processed != before.Processed ||
					after.Failed != before.Failed || after.Deferred != before.Deferred {
					t.Fatalf("stats after repair: %+v %v, want %+v", after, err, before)
				}
				queue, err := b.Queue(ctx, "q", t0.Add(time.Minute))
				wantQueue := kiq.QueueStats{Name: "q"}
				if actual == kiq.StatePending {
					wantQueue.Pending, wantQueue.LatencySeconds = 1, 60
				}
				if err != nil || queue != wantQueue {
					t.Fatalf("queue after repair: %+v %v, want %+v", queue, err, wantQueue)
				}
				for _, state := range kiq.States {
					list, err := b.List(ctx, backend.ListQuery{State: state, Queue: "q", Limit: 10})
					if err != nil || (len(list.Jobs) == 1) != (state == actual) {
						t.Fatalf("%s jobs of q: %+v %v", state, list, err)
					}
				}
			})
		}
	}
}

// Stale filtered entries cost list slots: a page of one job stayed empty.
// Repair must return the healthy job to the first page and correct latency.
func TestStaleRepairRestoresPagesAndLatency(t *testing.T) {
	for _, budget := range []int{1, 2, 200} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			b, _, prefix := open(t)
			ctx := t.Context()
			claimBudgetOf(t, budget)
			var gone []kiq.Job
			for i := range 5 {
				j := mustEnqueue(t, b, job("q", t0.Add(-time.Hour), nil))
				gone = append(gone, j)
				if i%2 == 0 {
					b.client.Del(ctx, prefix+"job:"+j.ID)
				} else {
					b.client.HSet(ctx, prefix+"job:"+j.ID, "state", "completed")
				}
				if i == 4 {
					// Only the inspected head still names this job's queue.
					b.client.Del(ctx, prefix+"indexmeta:"+j.ID)
				}
			}
			waiting := mustEnqueue(t, b, job("q", t0.Add(-time.Second), map[string]string{"host": "other"}))
			later := job("q", t0.Add(time.Minute), nil)
			mustEnqueue(t, b, later)
			for _, j := range gone {
				addMemberships(t, b, kiq.StateScheduled, j, "-", t0.Add(-time.Minute))
			}
			if _, ok := claimWith(t, b, nil, "q"); ok {
				t.Fatal("claimed a stale entry")
			}
			stats, err := b.Queue(ctx, "q", t0)
			if err != nil || stats.Pending != 1 || stats.LatencySeconds != 1 {
				t.Fatalf("queue after claim: %+v %v", stats, err)
			}
			for state, want := range map[kiq.State]string{kiq.StatePending: waiting.ID, kiq.StateScheduled: later.ID} {
				for _, queue := range []string{"", "q"} {
					list, err := b.List(ctx, backend.ListQuery{State: state, Queue: queue, Limit: 1})
					if err != nil || len(list.Jobs) != 1 || list.Jobs[0].ID != want || list.NextCursor != "" {
						t.Fatalf("%s page of queue %q: %+v %v", state, queue, list, err)
					}
				}
			}
		})
	}
}

// One tick may move a job and also hold a stale entry for it from another
// group. Cleaning that entry must respect the state the job has just entered,
// whichever group goes first.
func TestStaleTwinOfJobMovedByTick(t *testing.T) {
	for _, actual := range []kiq.State{kiq.StateRetrying, kiq.StateActive} {
		for first := 1; first <= 4; first++ {
			t.Run(fmt.Sprintf("%s/first=%d", actual, first), func(t *testing.T) {
				b, _, prefix := open(t)
				ctx := t.Context()
				j := mustEnqueue(t, b, job("q", t0, nil))
				moveTo(t, b, j, actual)
				for _, stale := range []kiq.State{kiq.StateScheduled, kiq.StateDeferred} {
					addMemberships(t, b, stale, j, "-", t0)
				}
				b.client.Set(ctx, prefix+"tick:next", first, 0)
				now := t0.Add(24 * time.Hour)
				result, err := b.Tick(ctx, backend.Tick{Now: now})
				if err != nil || result.Promoted+result.Expired != 1 {
					t.Fatalf("tick: %+v %v", result, err)
				}
				if got, want := memberships(t, b, j.ID), []string{"heads:q", "queue:q", "ready:-:q", "state:pending"}; !slices.Equal(got, want) {
					t.Fatalf("indexes after tick: %v, want %v", got, want)
				}
				if got, ok := claimWith(t, b, nil, "q"); !ok || got.ID != j.ID {
					t.Fatalf("claimed %q %v after tick, want %s", got.ID, ok, j.ID)
				}
			})
		}
	}
}

// Removing a job also removes its index provenance, after which a leftover
// per-queue entry could no longer be located. Pruning and deletion therefore
// clear every index first.
func TestRemovalLeavesNoStaleTwins(t *testing.T) {
	for _, operation := range []string{"prune", "delete"} {
		t.Run(operation, func(t *testing.T) {
			b, _, prefix := open(t)
			ctx := t.Context()
			j := mustEnqueue(t, b, job("q", t0, nil))
			moveTo(t, b, j, kiq.StateCompleted)
			for _, state := range kiq.States {
				if state != kiq.StateCompleted {
					addMemberships(t, b, state, j, "-", t0.Add(48*time.Hour))
				}
			}
			// A partial repair can remove the queue index while leaving
			// the requirement set and its head behind.
			if err := b.client.ZRem(ctx, prefix+"queue:q", j.ID).Err(); err != nil {
				t.Fatal(err)
			}
			cutoff := t0.Add(25 * time.Hour)
			if operation == "prune" {
				if result, err := b.Tick(ctx, backend.Tick{Now: cutoff, CompletedBefore: cutoff}); err != nil || result.Pruned != 1 {
					t.Fatalf("prune: %+v %v", result, err)
				}
			} else if err := b.Delete(ctx, j.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Get(ctx, j.ID); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("job kept: %v", err)
			}
			if got := memberships(t, b, j.ID); len(got) != 0 {
				t.Fatalf("removed job still indexed in %v", got)
			}
			if b.client.Exists(ctx, prefix+"indexmeta:"+j.ID).Val() != 0 {
				t.Fatal("index provenance kept")
			}
		})
	}
}

// A stale head can survive a partial restore even when its ready membership
// is gone or no longer first. Once the real lease expires the hash is pending
// again, but the job must not reclaim its old position ahead of waiting work.
func TestClaimAfterPartialReadyRepair(t *testing.T) {
	for _, damage := range []string{"missing-ready", "non-head", "head-only"} {
		t.Run(damage, func(t *testing.T) {
			b, _, prefix := open(t)
			ctx := t.Context()
			claimBudgetOf(t, 1)
			active := mustEnqueue(t, b, job("q", t0.Add(-time.Hour), nil))
			moveTo(t, b, active, kiq.StateActive)
			waiting := mustEnqueue(t, b, job("q", t0, nil))
			addMemberships(t, b, kiq.StateScheduled, active, "-", active.RunAt)
			addMemberships(t, b, kiq.StatePending, active, "-", active.RunAt)
			switch damage {
			case "non-head":
				if err := b.client.ZAdd(ctx, prefix+"ready:-:q", redis.Z{Score: float64(t0.Add(time.Minute).UnixMilli()), Member: active.ID}).Err(); err != nil {
					t.Fatal(err)
				}
			default:
				if err := b.client.ZRem(ctx, prefix+"ready:-:q", active.ID).Err(); err != nil {
					t.Fatal(err)
				}
				if damage == "head-only" {
					for _, key := range []string{"queue:q", "state:pending"} {
						if err := b.client.ZRem(ctx, prefix+key, active.ID).Err(); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if _, err := b.Tick(ctx, backend.Tick{Now: t0}); err != nil {
				t.Fatal(err)
			}
			if damage != "head-only" && slices.Contains(memberships(t, b, active.ID), "heads:q") {
				t.Error("maintenance left a stale head with a known score")
			}
			now := t0.Add(25 * time.Hour)
			if _, err := b.Tick(ctx, backend.Tick{Now: now}); err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{waiting.ID, active.ID} {
				got, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: now, Deadline: now.Add(time.Minute)})
				if err != nil || !ok || got.ID != want {
					t.Fatalf("after expiry got %q %v %v, want %s", got.ID, ok, err, want)
				}
			}
		})
	}
}

// An old pending index whose hash disappeared or changed state does not
// take part in reindexing. A layout-2 head may be the only way to find it.
func TestClaimCleansStaleLayout2Head(t *testing.T) {
	for _, actual := range []kiq.State{"missing", kiq.StateCompleted} {
		t.Run(string(actual), func(t *testing.T) {
			b, _, prefix := open(t)
			ctx := t.Context()
			claimBudgetOf(t, 1)
			sig := sha1hex(`{"gpu":"nvenc"}`)
			j := mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"gpu": "nvenc"}))
			var want []string
			if actual == kiq.StateCompleted {
				moveTo(t, b, j, actual)
				want = memberships(t, b, j.ID)
				addMemberships(t, b, kiq.StatePending, j, sig, j.RunAt)
			}
			pipe := b.client.Pipeline()
			if actual == "missing" {
				pipe.Del(ctx, prefix+"job:"+j.ID)
			}
			pipe.Del(ctx, prefix+"indexmeta:"+j.ID, prefix+"heads:q")
			pipe.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: fmt.Sprintf("%016d:%s:%s", j.RunAt.UnixMilli(), j.ID, sig)})
			pipe.Set(ctx, prefix+"layout", "2", 0)
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			upgraded, _ := reopen(t, prefix)
			if got, ok := claimWith(t, upgraded, j.Requires, "q"); ok {
				t.Fatalf("claimed stale layout-2 job: %+v", got)
			}
			if got := memberships(t, upgraded, j.ID); !slices.Equal(got, want) {
				t.Fatalf("after migration and claim: %v, want %v", got, want)
			}
			if q, err := upgraded.Queue(ctx, "q", t0); err != nil || q.Pending != 0 || q.LatencySeconds != 0 {
				t.Fatalf("queue after migration and claim: %+v %v", q, err)
			}
		})
	}
}

// A head can be the only way to reach a healthy pending job whose ready
// entry is missing. Its timestamp may also be stale, so use the job's runAt
// to restore order before considering the lease.
func TestClaimRestoresMissingReadyMember(t *testing.T) {
	for _, budget := range []int{1, 200} {
		for _, scenario := range []string{"alone", "first", "stale-head"} {
			t.Run(fmt.Sprintf("%d/%s", budget, scenario), func(t *testing.T) {
				b, _, prefix := open(t)
				ctx := t.Context()
				claimBudgetOf(t, budget)
				early := t0.Add(-time.Hour)
				j := mustEnqueue(t, b, job("q", early, nil))
				want := []string{j.ID}
				if scenario != "alone" {
					next := mustEnqueue(t, b, job("q", t0.Add(-time.Minute), nil))
					want = append(want, next.ID)
				}
				if err := b.client.ZRem(ctx, prefix+"ready:-:q", j.ID).Err(); err != nil {
					t.Fatal(err)
				}
				if scenario == "stale-head" {
					// The old head sorts first but the job was requeued later.
					pipe := b.client.Pipeline()
					pipe.HSet(ctx, prefix+"job:"+j.ID, "runAt", t0.UnixMilli())
					for _, key := range []string{"state:pending", "queue:q"} {
						pipe.ZAdd(ctx, prefix+key, redis.Z{Score: float64(t0.UnixMilli()), Member: j.ID})
					}
					if _, err := pipe.Exec(ctx); err != nil {
						t.Fatal(err)
					}
					slices.Reverse(want)
				}
				for _, id := range want {
					if got, ok := claimWith(t, b, nil, "q"); !ok || got.ID != id || got.Attempt != 1 {
						t.Fatalf("claimed %q %v on attempt %d, want %q on attempt 1", got.ID, ok, got.Attempt, id)
					}
				}
				if q, err := b.Queue(ctx, "q", t0); err != nil || q.Pending != 0 || q.LatencySeconds != 0 {
					t.Fatalf("queue after claims: %+v %v", q, err)
				}
			})
		}
	}
}
