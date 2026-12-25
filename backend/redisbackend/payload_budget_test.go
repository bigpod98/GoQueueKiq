package redisbackend

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func stringArgs(size int) []byte {
	return []byte(`"` + strings.Repeat("x", size-2) + `"`)
}

func TestClaimPayloadBudget(t *testing.T) {
	for _, size := range []int{20 << 10, kiq.DefaultArgsLimit} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			b, calls, prefix := open(t)
			for i := range 12 {
				j := job("q", t0, map[string]string{"host": fmt.Sprint(i)})
				j.Args = stringArgs(size)
				mustEnqueue(t, b, j)
				if size == 20<<10 {
					// Exercise the Lua budget with legacy unstamped args.
					if err := b.client.HDel(t.Context(), prefix+"job:"+j.ID, "argsSHA1").Err(); err != nil {
						t.Fatal(err)
					}
				}
			}
			want := mustEnqueue(t, b, job("q", t0, nil))
			if err := b.scripts["claim"].Load(t.Context(), b.client).Err(); err != nil {
				t.Fatal(err)
			}
			calls.reset()
			got, ok := claimWith(t, b, nil, "q")
			if !ok || got.ID != want.ID {
				t.Fatalf("claimed %q, want %q", got.ID, want.ID)
			}
			if n := calls.scripts[b.scripts["claim"].Hash()]; n < 3 || n > 6 {
				t.Fatalf("12 incompatible heads took %d scripts", n)
			}
		})
	}
}

func TestTickSharesPayloadBudgetAcrossStates(t *testing.T) {
	b, _, prefix := open(t)
	for _, state := range []kiq.State{kiq.StateScheduled, kiq.StateRetrying, kiq.StateDeferred, kiq.StateActive} {
		for range 3 {
			j := job("q", t0, nil)
			j.State, j.Args = state, stringArgs(kiq.DefaultArgsLimit)
			if state == kiq.StateActive {
				j.Attempt = 1
			}
			mustEnqueue(t, b, j)
		}
	}
	promoted, expired := 0, 0
	for i := range 4 {
		r, err := b.Tick(t.Context(), backend.Tick{Now: t0, ReplayBefore: t0})
		if err != nil {
			t.Fatal(err)
		}
		if n := r.Promoted + r.Expired; n > 4 || (n == 0 && promoted+expired < 12) {
			t.Fatalf("tick %d exceeded its shared budget or stalled: %+v", i, r)
		}
		promoted += r.Promoted
		expired += r.Expired
		if i == 0 && b.client.Get(t.Context(), prefix+"replay:before").Val() != ms(t0) {
			t.Fatal("full validation budget postponed the replay cutoff")
		}
	}
	if promoted != 9 || expired != 3 {
		t.Fatalf("drained %d promotions, %d expirations", promoted, expired)
	}
}

// Smaller payloads should not reduce throughput below that of 1 MiB jobs.
// With no metadata the native byte budget determines the batch size.
func TestTickBatchesMidSizeJobs(t *testing.T) {
	for _, size := range []int{1024, 16 << 10, 40 << 10, 64 << 10, 70 << 10} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			b, _, _ := open(t)
			const count = 100
			args := stringArgs(size)
			for i := range count {
				j := job("q", t0, nil)
				j.State, j.Args = kiq.StateScheduled, args
				if i >= 80 {
					j.State, j.Attempt = kiq.StateActive, 1
				}
				mustEnqueue(t, b, j)
			}
			remaining := count
			var promoted, expired int
			for remaining > 0 {
				r, err := b.Tick(t.Context(), backend.Tick{Now: t0})
				want := min(remaining, (4<<20)/size)
				if err != nil || r.Promoted+r.Expired != want {
					t.Fatalf("tick with %d left: %+v %v, want %d transitions", remaining, r, err, want)
				}
				promoted += r.Promoted
				expired += r.Expired
				remaining -= want
			}
			if promoted != 80 || expired != 20 {
				t.Fatalf("promoted %d, expired %d", promoted, expired)
			}
		})
	}
}

// A stamp proves that a nonempty payload was stored. Without one, legacy
// jobs with omitted args must still be claimable.
func TestMissingStampedArgs(t *testing.T) {
	for _, state := range []kiq.State{kiq.StatePending, kiq.StateScheduled, kiq.StateActive} {
		for _, damage := range []string{"empty", "deleted"} {
			t.Run(string(state)+"/"+damage, func(t *testing.T) {
				b, _, prefix := open(t)
				ctx := t.Context()
				j := job("q", t0.Add(-time.Minute), nil)
				j.Args, j.UniqueKey = stringArgs(65), "held"
				if state == kiq.StateScheduled {
					j.State, j.RunAt = state, t0.Add(time.Minute)
				}
				mustEnqueue(t, b, j)
				moveTo(t, b, j, state)
				legacy := job("q", t0, nil)
				legacy.Args = nil
				mustEnqueue(t, b, legacy)
				if !b.client.HExists(ctx, prefix+"job:"+j.ID, "argsSHA1").Val() {
					t.Fatal("expected a stamped payload")
				}
				for _, id := range []string{j.ID, legacy.ID} {
					key := prefix + "job:" + id
					if damage == "deleted" {
						if err := b.client.HDel(ctx, key, "args").Err(); err != nil {
							t.Fatal(err)
						}
					} else if err := b.client.HSet(ctx, key, "args", "").Err(); err != nil {
						t.Fatal(err)
					}
				}
				now := t0.Add(24 * time.Hour)
				if state != kiq.StatePending {
					if r, err := b.Tick(ctx, backend.Tick{Now: now}); err != nil || r != (backend.TickResult{}) {
						t.Fatalf("tick counted a damaged job: %+v %v", r, err)
					}
				}
				got, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, WorkerID: "w",
					LeaseID: kiq.NewToken(), Now: now, Deadline: now.Add(time.Minute)})
				if err != nil || !ok || got.ID != legacy.ID || len(got.Args) != 0 {
					t.Fatalf("claim: %q %v %v, want unstamped job %q", got.ID, ok, err, legacy.ID)
				}
				if !b.client.HExists(ctx, prefix+"quarantine", j.ID).Val() ||
					b.client.Exists(ctx, prefix+"unique:held").Val() != 0 || len(memberships(t, b, j.ID)) != 0 {
					t.Fatal("damaged job was not quarantined with its indexes and unique key released")
				}
			})
		}
	}
}

func TestLargeArgsContinuationRechecksBytes(t *testing.T) {
	for _, script := range []string{"claim", "tick"} {
		t.Run(script, func(t *testing.T) {
			b, _, prefix := open(t)
			other, _ := reopen(t, prefix)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			j := job("q", t0, nil)
			var earlier kiq.Job
			if script == "tick" {
				j.State = kiq.StateScheduled
				earlier = job("q", t0.Add(-time.Second), nil)
				earlier.State = kiq.StateScheduled
				mustEnqueue(t, b, earlier)
			}
			j.Args = stringArgs(kiq.DefaultArgsLimit)
			mustEnqueue(t, b, j)
			// A legacy job lacks the large-args validation stamp.
			key := prefix + "job:" + j.ID
			if err := b.client.HDel(ctx, key, "argsSHA1").Err(); err != nil {
				t.Fatal(err)
			}
			if err := b.scripts[script].Load(ctx, b.client).Err(); err != nil {
				t.Fatal(err)
			}
			b.client.(*redis.Client).AddHook(&afterClaim{hash: b.scripts[script].Hash(), fn: func() {
				if other.client.Exists(ctx, prefix+"replay:before").Val() != 0 ||
					other.client.HGet(ctx, key, "state").Val() != string(j.State) {
					t.Error("preflight partially committed the operation")
				}
				if earlier.ID != "" && other.client.HGet(ctx, prefix+"job:"+earlier.ID, "state").Val() != string(earlier.State) {
					t.Error("preflight committed an earlier due job")
				}
				j.Args[len(j.Args)-2] = '\n'
				if err := other.client.HSet(ctx, key, "args", string(j.Args)).Err(); err != nil {
					t.Error(err)
				}
			}})
			if script == "tick" {
				r, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: t0})
				if err != nil || r.Promoted != 1 || b.client.Get(ctx, prefix+"replay:before").Val() != ms(t0) {
					t.Fatalf("tick after concurrent edit: %+v %v", r, err)
				}
			} else {
				req := backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: "operation", Now: t0, Deadline: t0.Add(time.Hour)}
				for range 2 {
					if _, ok, err := b.Claim(ctx, req); err != nil || ok {
						t.Fatalf("claim/replay after concurrent edit: %v %v", ok, err)
					}
				}
			}
			if !b.client.HExists(ctx, prefix+"quarantine", j.ID).Val() || b.client.HGet(ctx, key, "attempt").Val() != "0" {
				t.Fatal("edited payload was not quarantined before transition")
			}
		})
	}
}

// editDuringValidation runs a concurrent change after each external
// validation request, including retries.
type editDuringValidation struct {
	afterClaim
	edits int
}

func (h *editDuringValidation) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == "evalsha" && err == nil && cmd.Args()[1] == h.hash {
			values, _ := cmd.(*redis.Cmd).Val().([]any)
			// Tick returns the checked job ID first. A successful claim returns an integer.
			tickPreflight := false
			if len(values) == 2 {
				_, tickPreflight = values[0].(string)
			}
			if tickPreflight || len(values) == 5 {
				h.edits++
				h.fn()
			}
		}
		return err
	}
}

// An incompatible job promoted ahead of the checked head can consume the
// next script's entire byte budget. That suspension must not spend a retry
// intended for a change to the checked job's args.
func TestClaimKeepsPayloadVerdictAcrossPromotions(t *testing.T) {
	for _, change := range []bool{false, true} {
		t.Run(fmt.Sprintf("change=%v", change), func(t *testing.T) {
			ctx := t.Context()
			b, _, prefix := open(t)
			writer, _ := reopen(t, prefix)
			for i := range 2 {
				j := job("q", t0.Add(time.Duration(i-10)*time.Minute), map[string]string{"other": fmt.Sprint(i)})
				j.State = kiq.StateScheduled
				j.Args = stringArgs((64 << 10) - len(`{"other":"0"}`))
				mustEnqueue(t, b, j)
				if err := b.client.HDel(ctx, prefix+"job:"+j.ID, "argsSHA1").Err(); err != nil {
					t.Fatal(err)
				}
			}
			// Legacy jobs have no stamp at 64 KiB. Only the matching
			// job's combined args and metadata exceed the Lua budget.
			first := job("q", t0.Add(-time.Minute), map[string]string{"gpu": "nvenc"})
			first.Args = stringArgs(64 << 10)
			mustEnqueue(t, b, first)
			if err := b.client.HDel(ctx, prefix+"job:"+first.ID, "argsSHA1").Err(); err != nil {
				t.Fatal(err)
			}
			mustEnqueue(t, b, job("q", t0, nil))
			script := b.scripts["claim"]
			if err := script.Load(ctx, b.client).Err(); err != nil {
				t.Fatal(err)
			}
			hook := &editDuringValidation{afterClaim: afterClaim{hash: script.Hash()}}
			hook.fn = func() {
				if hook.edits <= 2 {
					if r, err := writer.Tick(ctx, backend.Tick{Now: t0}); err != nil || r.Promoted != 1 {
						t.Fatalf("promotion during validation: %+v %v", r, err)
					}
				}
				if change && hook.edits == 1 {
					first.Args[1] = 'y'
					if err := writer.client.HSet(ctx, prefix+"job:"+first.ID, "args", string(first.Args)).Err(); err != nil {
						t.Fatal(err)
					}
				}
			}
			b.client.(*redis.Client).AddHook(hook)
			got, ok := claimWith(t, b, first.Requires, "q")
			if !ok || got.ID != first.ID || !slices.Equal(got.Args, first.Args) {
				t.Fatalf("claimed %q %v after %d checks, want %q with current args", got.ID, ok, hook.edits, first.ID)
			}
			want := 1
			if change {
				want++
			}
			if hook.edits != want {
				t.Fatalf("got %d payload checks, want %d", hook.edits, want)
			}
		})
	}
}

func TestChangingLegacyArgsDoNotStallOtherJobs(t *testing.T) {
	for _, op := range []string{"tick", "claim"} {
		t.Run(op, func(t *testing.T) {
			b, _, prefix := open(t)
			writer, _ := reopen(t, prefix)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			changing := job("q", t0.Add(-time.Second), map[string]string{"host": "gpu"})
			changing.Args = stringArgs(80 << 10)
			healthy := job("q", t0, nil)
			if op == "tick" {
				changing.State = kiq.StateScheduled
				healthy.State, healthy.Attempt = kiq.StateActive, 1
			}
			mustEnqueue(t, b, changing)
			mustEnqueue(t, b, healthy)
			key := prefix + "job:" + changing.ID
			if err := b.client.HDel(ctx, key, "argsSHA1").Err(); err != nil {
				t.Fatal(err)
			}
			script := b.scripts[op]
			if err := script.Load(ctx, b.client).Err(); err != nil {
				t.Fatal(err)
			}
			hook := &editDuringValidation{afterClaim: afterClaim{hash: script.Hash()}}
			hook.fn = func() {
				changing.Args[1] ^= 1
				if err := writer.client.HSet(ctx, key, "args", string(changing.Args)).Err(); err != nil {
					t.Fatal(err)
				}
			}
			b.client.(*redis.Client).AddHook(hook)
			if op == "tick" {
				r, err := b.Tick(ctx, backend.Tick{Now: t0, ReplayBefore: t0})
				if err != nil || r.Expired != 1 || r.Promoted != 0 || b.client.Get(ctx, prefix+"replay:before").Val() != ms(t0) {
					t.Fatalf("other maintenance work stalled: %+v %v", r, err)
				}
			} else {
				got, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, Labels: changing.Requires, LeaseID: "lease", Now: t0, Deadline: t0.Add(time.Minute)})
				if err != nil || !ok || got.ID != healthy.ID {
					t.Fatalf("other claim stalled: got %s, %v %v", got.ID, ok, err)
				}
			}
			if hook.edits < 2 || hook.edits > maxPayloadChecks+1 || b.client.HGet(ctx, key, "state").Val() != string(changing.State) || b.client.HExists(ctx, prefix+"quarantine", changing.ID).Val() {
				t.Fatalf("changing job was settled or validation was unbounded: %d edits", hook.edits)
			}
		})
	}
}

func TestTickRotatesPastChangingLegacyJob(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       kiq.State
		limit       int
		competing   bool
		payloadSize int
		stableCount int
	}{
		{"same-state", kiq.StateScheduled, backend.DefaultTickLimit, false, 80 << 10, 1},
		{"same-state-limit-one", kiq.StateScheduled, 1, false, 80 << 10, 1},
		{"cross-state", kiq.StateRetrying, backend.DefaultTickLimit, false, 80 << 10, 1},
		{"cross-state-limit-one", kiq.StateRetrying, 1, false, 80 << 10, 1},
		{"two-changing-groups", kiq.StateScheduled, 1, true, 80 << 10, 1},
		{"validation-and-hash-budgets", kiq.StateRetrying, backend.DefaultTickLimit, false, kiq.DefaultArgsLimit, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, prefix := open(t)
			// The tick count below bounds progress. Allow time for the race
			// detector to process several MiB per pass on a busy runner.
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			enqueueLegacy := func(state kiq.State, at time.Time, marker byte) kiq.Job {
				j := job("q", at, nil)
				j.State, j.Args = state, stringArgs(tc.payloadSize)
				j.Args[1] = marker
				mustEnqueue(t, b, j)
				if err := b.client.HDel(ctx, prefix+"job:"+j.ID, "argsSHA1").Err(); err != nil {
					t.Fatal(err)
				}
				return j
			}
			changing := []kiq.Job{enqueueLegacy(kiq.StateScheduled, t0.Add(-time.Second), 'a')}
			var healthy []kiq.Job
			for i := range tc.stableCount {
				healthy = append(healthy, enqueueLegacy(tc.state, t0, byte('k'+i)))
			}
			if tc.competing {
				changing = append(changing, enqueueLegacy(kiq.StateRetrying, t0, 'c'))
			}
			writer, _ := reopen(t, prefix)
			script := b.scripts["tick"]
			if err := script.Load(ctx, b.client).Err(); err != nil {
				t.Fatal(err)
			}
			hook := &editDuringValidation{afterClaim: afterClaim{hash: script.Hash()}}
			hook.fn = func() {
				for _, j := range changing {
					j.Args[2] ^= 1
					if err := writer.client.HSet(ctx, prefix+"job:"+j.ID, "args", string(j.Args)).Err(); err != nil {
						t.Fatal(err)
					}
				}
			}
			b.client.(*redis.Client).AddHook(hook)
			tick := backend.Tick{Now: t0, ReplayBefore: t0, Limit: tc.limit}
			// Each of the four groups gets a first turn per rotation. Allow a
			// full rotation per legacy job, which may need its own Go verdict.
			promoted := 0
			for range 4 * (len(changing) + len(healthy)) {
				r, err := b.Tick(ctx, tick)
				if err != nil {
					t.Fatal(err)
				}
				promoted += r.Promoted
				if promoted >= len(healthy) {
					break
				}
			}
			for _, j := range healthy {
				if b.client.HGet(ctx, prefix+"job:"+j.ID, "state").Val() != string(kiq.StatePending) {
					t.Fatalf("a changing legacy job starved job %s (%d of %d promoted)", j.ID, promoted, len(healthy))
				}
			}
			for _, j := range changing {
				if b.client.HGet(ctx, prefix+"job:"+j.ID, "state").Val() != string(j.State) {
					t.Fatal("tick transitioned a job with an unstable payload")
				}
			}

			// A replica that sees the older jobs stabilize can promote them.
			for range len(changing) {
				if r, err := writer.Tick(ctx, tick); err != nil || r.Promoted != 1 {
					t.Fatalf("stable legacy job did not recover: %+v, %v", r, err)
				}
			}
		})
	}
}

func TestOversizedStoredMetadataIsQuarantined(t *testing.T) {
	b, _, prefix := open(t)
	ctx := t.Context()
	raw := `{"message":"` + strings.Repeat("x", 2<<20) + `"}`
	var jobs []kiq.Job
	for _, field := range []string{"requires", "progress", "lastError", "lastDeferral"} {
		j := job("q", t0, nil)
		j.State = kiq.StateScheduled
		mustEnqueue(t, b, j)
		if err := b.client.HSet(ctx, prefix+"job:"+j.ID, field, raw).Err(); err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, j)
	}
	r, err := b.Tick(ctx, backend.Tick{Now: t0})
	if err != nil || r.Promoted != 0 {
		t.Fatalf("oversized metadata promoted: %+v %v", r, err)
	}
	for _, j := range jobs {
		if !b.client.HExists(ctx, prefix+"quarantine", j.ID).Val() {
			t.Fatalf("job %s missing from quarantine", j.ID)
		}
	}
}

func TestDistinctLegacyLargeArgsProgress(t *testing.T) {
	b, _, prefix := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var ids []string
	for i := range 3 {
		j := job("q", t0, nil)
		j.State, j.Args = kiq.StateScheduled, stringArgs(80<<10)
		j.Args[1] = byte('a' + i)
		if i == 1 {
			j.Args[2] = '\n'
		}
		mustEnqueue(t, b, j)
		key := prefix + "job:" + j.ID
		if i == 1 && b.client.HExists(ctx, key, "argsSHA1").Val() {
			t.Fatal("backend stamped invalid direct-enqueue args")
		}
		if err := b.client.HDel(ctx, key, "argsSHA1").Err(); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, j.ID)
	}
	for range 3 {
		if _, err := b.Tick(ctx, backend.Tick{Now: t0}); err != nil {
			t.Fatal(err)
		}
	}
	if n := b.client.ZCard(ctx, prefix+"state:pending").Val(); n != 2 || !b.client.HExists(ctx, prefix+"quarantine", ids[1]).Val() {
		t.Fatalf("legacy batch stalled or accepted damaged args: %d pending", n)
	}
}

func TestMigrationChargesRequirementBytes(t *testing.T) {
	b, _, prefix := open(t)
	ctx := t.Context()
	requires := `{"host":"other"}` + strings.Repeat(" ", 32<<10)
	for range 5 {
		j := mustEnqueue(t, b, job("q", t0, nil))
		if err := b.client.HSet(ctx, prefix+"job:"+j.ID, "requires", requires).Err(); err != nil {
			t.Fatal(err)
		}
		if err := b.client.Del(ctx, prefix+"indexmeta:"+j.ID).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.client.Set(ctx, prefix+"layout", "3", 0).Err(); err != nil {
		t.Fatal(err)
	}
	fresh, calls := reopen(t, prefix)
	if err := fresh.ensureLayout(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"provenance", "reindex"} {
		if n := calls.scripts[fresh.scripts[name].Hash()]; n < 5 {
			t.Fatalf("%s consumed five 32+ KiB requirements in %d scripts", name, n)
		}
	}
	if n := b.client.ZCard(ctx, prefix+"ready:"+sha1hex(requires)+":q").Val(); n != 5 {
		t.Fatalf("only %d legacy jobs were reindexed", n)
	}
}

func TestMigrationQuarantinesOversizedRequirements(t *testing.T) {
	for _, tc := range []struct {
		layout string
		at     time.Time
	}{
		{"2", t0.Add(-time.Second)},
		{"2", time.UnixMilli(-9007199254740991)},
		{"3", t0.Add(-time.Second)},
	} {
		t.Run(fmt.Sprintf("layout%s/%d", tc.layout, tc.at.UnixMilli()), func(t *testing.T) {
			testMigrationQuarantinesOversizedRequirements(t, tc.layout, tc.at)
		})
	}
}

func testMigrationQuarantinesOversizedRequirements(t *testing.T, layout string, at time.Time) {
	b, _, prefix := open(t)
	ctx := t.Context()
	requires := `{"host":"` + strings.Repeat("x", 2<<20) + `"}`
	sig := sha1hex(`{"host":"old"}`)
	var damaged []kiq.Job
	for _, queueIndex := range []bool{true, false} {
		j := job("q", at, map[string]string{"host": "old"})
		j.UniqueKey = j.ID
		mustEnqueue(t, b, j)
		pipe := b.client.Pipeline()
		pipe.HSet(ctx, prefix+"job:"+j.ID, "requires", requires)
		pipe.Del(ctx, prefix+"indexmeta:"+j.ID)
		if !queueIndex {
			// Legacy layouts may only have the global state index.
			pipe.ZRem(ctx, prefix+"queue:q", j.ID)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatal(err)
		}
		damaged = append(damaged, j)
	}
	healthy := mustEnqueue(t, b, job("q", t0, nil))
	if layout == "2" {
		// The two damaged jobs originally shared one requirement set and head.
		heads, err := b.client.ZRange(ctx, prefix+"heads:q", 0, -1).Result()
		if err != nil || len(heads) != 2 {
			t.Fatalf("initial ready heads: %v, %v", heads, err)
		}
		pipe := b.client.Pipeline()
		pipe.Del(ctx, prefix+"heads:q")
		for _, h := range heads {
			runAt := at
			if strings.HasSuffix(h, ":-") {
				runAt = healthy.RunAt
			}
			_, suffix, _ := strings.Cut(h, ":")
			pipe.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: fmt.Sprintf("%016d:%s", runAt.UnixMilli(), suffix)})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.client.Set(ctx, prefix+"layout", layout, 0).Err(); err != nil {
		t.Fatal(err)
	}
	fresh, _ := reopen(t, prefix)
	queues, err := fresh.Queues(ctx, t0)
	if err != nil || len(queues) != 1 || queues[0].Pending != 1 {
		t.Fatalf("first summary after migration: %+v, %v", queues, err)
	}
	stats, err := fresh.Stats(ctx)
	if err != nil || stats.Quarantined != int64(len(damaged)) || stats.States[kiq.StatePending] != 1 {
		t.Fatalf("stats after migration: %+v, %v", stats, err)
	}
	for _, j := range damaged {
		if !b.client.HExists(ctx, prefix+"quarantine", j.ID).Val() ||
			b.client.HGet(ctx, prefix+"job:"+j.ID, "requires").Val() != requires ||
			b.client.HExists(ctx, prefix+"indexmeta:"+j.ID, "sig").Val() ||
			b.client.Exists(ctx, prefix+"unique:"+j.UniqueKey).Val() != 0 {
			t.Fatalf("oversized requirements on %s were indexed or lost during migration", j.ID)
		}
	}
	if got, ok := claimWith(t, fresh, nil, "q"); !ok || got.ID != healthy.ID {
		t.Fatalf("could not claim healthy job after migration: %s %v", got.ID, ok)
	}
	if heads, err := b.client.ZCard(ctx, prefix+"heads:q").Result(); err != nil || heads != 0 {
		t.Fatalf("legacy ready heads after claim: %d, %v", heads, err)
	}
	if jobs, err := b.client.ZCard(ctx, prefix+"ready:"+sig+":q").Result(); err != nil || jobs != 0 {
		t.Fatalf("legacy ready set after claim: %d, %v", jobs, err)
	}
}

func BenchmarkRedisLargePayloads(b *testing.B) {
	for _, operation := range []string{"incompatible-heads", "due-jobs", "oversized-metadata"} {
		b.Run(operation, func(b *testing.B) {
			const count = 32
			store, _, prefix := open(b)
			control, _, _ := open(b)
			held := mustEnqueue(b, control, job("heartbeat", t0, nil))
			leased, ok := claimWith(b, control, nil, "heartbeat")
			if !ok || leased.ID != held.ID {
				b.Fatal("missing heartbeat lease")
			}
			lease := backend.LeaseRef{JobID: leased.ID, LeaseID: leased.LeaseID, WorkerID: leased.WorkerID}
			args := stringArgs(kiq.DefaultArgsLimit)
			ctx := b.Context()
			oversizedProgress := `{"message":"` + strings.Repeat("x", 2<<20) + `"}`
			var samples []time.Duration
			for b.Loop() {
				b.StopTimer()
				for i := range count {
					j := job("q", t0, map[string]string{"host": fmt.Sprint(i)})
					if operation != "oversized-metadata" {
						j.Args = args
					}
					if operation != "incompatible-heads" {
						j.State = kiq.StateScheduled
					}
					mustEnqueue(b, store, j)
					if operation == "oversized-metadata" {
						if err := store.client.HSet(ctx, prefix+"job:"+j.ID, "progress", oversizedProgress).Err(); err != nil {
							b.Fatal(err)
						}
					}
				}
				stop, finished := make(chan struct{}), make(chan struct{})
				go func() {
					defer close(finished)
					for {
						start := time.Now()
						_, err := control.Heartbeat(ctx, lease, t0, t0.Add(time.Minute), nil)
						samples = append(samples, time.Since(start))
						if err != nil {
							b.Error(err)
							return
						}
						select {
						case <-stop:
							return
						case <-time.After(time.Millisecond):
						}
					}
				}()
				b.StartTimer()
				if operation == "incompatible-heads" {
					if _, ok := claimWith(b, store, nil, "q"); ok {
						b.Error("unexpected claim")
					}
				} else if operation == "oversized-metadata" {
					if _, err := store.Tick(ctx, backend.Tick{Now: t0}); err != nil || store.client.HLen(ctx, prefix+"quarantine").Val() != count {
						b.Errorf("quarantining oversized records: %v", err)
					}
				} else {
					for left := count; left > 0; {
						r, err := store.Tick(ctx, backend.Tick{Now: t0})
						if err != nil || r.Promoted == 0 {
							b.Errorf("draining due jobs: %+v %v", r, err)
							break
						}
						left -= r.Promoted
					}
				}
				b.StopTimer()
				close(stop)
				<-finished
				keys, err := store.client.Keys(ctx, prefix+"*").Result()
				if err != nil {
					b.Fatal(err)
				}
				if err := store.client.Unlink(ctx, keys...).Err(); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			slices.Sort(samples)
			b.ReportMetric(float64(samples[len(samples)*95/100].Microseconds())/1000, "ms/heartbeat-p95")
			b.ReportMetric(float64(samples[len(samples)-1].Microseconds())/1000, "ms/heartbeat-max")
			b.ReportMetric(count, "jobs/op")
		})
	}
}
