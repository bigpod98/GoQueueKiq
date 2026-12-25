package redisbackend

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// counter counts commands by name, including those sent in pipelines, and
// script calls by script hash.
type counter struct {
	mu       sync.Mutex
	commands map[string]int
	scripts  map[string]int
}

func (c *counter) record(cmd redis.Cmder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := strings.ToLower(cmd.Name())
	c.commands[name]++
	if args := cmd.Args(); (name == "evalsha" || name == "eval") && len(args) > 1 {
		c.scripts[fmt.Sprint(args[1])]++
	}
}

func (c *counter) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commands, c.scripts = map[string]int{}, map[string]int{}
}

func (c *counter) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (c *counter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		c.record(cmd)
		return next(ctx, cmd)
	}
}

func (c *counter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			c.record(cmd)
		}
		return next(ctx, cmds)
	}
}

func testOptions(t testing.TB) *redis.Options {
	t.Helper()
	url := os.Getenv("KIQ_TEST_REDIS_URL")
	if url == "" {
		t.Skip("KIQ_TEST_REDIS_URL is not set")
	}
	options, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	return options
}

// open returns a backend on a fresh prefix whose commands are counted.
func open(t testing.TB) (*Backend, *counter, string) {
	t.Helper()
	options := testOptions(t)
	prefix := "{kiqtest-" + kiq.NewToken()[:12] + "}:"
	t.Cleanup(func() {
		ctx := context.Background()
		cleanup := redis.NewClient(options)
		defer cleanup.Close()
		keys, _ := cleanup.Keys(ctx, prefix+"*").Result()
		if len(keys) > 0 {
			cleanup.Del(ctx, keys...)
		}
	})
	b, c := reopen(t, prefix)
	return b, c, prefix
}

func reopen(t testing.TB, prefix string) (*Backend, *counter) {
	t.Helper()
	client := redis.NewClient(testOptions(t))
	c := &counter{}
	c.reset()
	client.AddHook(c)
	b := New(client, Options{Prefix: prefix})
	t.Cleanup(func() { _ = b.Close() })
	return b, c
}

var seq int

// sha1hex matches redis.sha1hex in scripts.
func sha1hex(value string) string {
	sum := sha1.Sum([]byte(value))
	return hex.EncodeToString(sum[:])
}

func job(queue string, runAt time.Time, requires map[string]string) kiq.Job {
	seq++
	state := kiq.StatePending
	if runAt.After(t0) {
		state = kiq.StateScheduled
	}
	return kiq.Job{
		ID: kiq.NewID(t0.Add(time.Duration(seq) * time.Millisecond)), Queue: queue, Type: "test.job",
		Args: json.RawMessage(`{}`), State: state, MaxAttempts: 3, MaxDeferrals: 2, CreatedAt: t0, RunAt: runAt,
		Requires: requires,
	}
}

func mustEnqueue(t testing.TB, b *Backend, job kiq.Job) kiq.Job {
	t.Helper()
	stored, created, err := b.Enqueue(context.Background(), job)
	if err != nil || !created {
		t.Fatalf("Enqueue: %v %v", created, err)
	}
	return stored
}

func claimWith(t testing.TB, b *Backend, labels map[string]string, queues ...string) (kiq.Job, bool) {
	t.Helper()
	job, ok, err := b.Claim(context.Background(), backend.Claim{Queues: queues, Labels: labels, WorkerID: "w",
		LeaseID: kiq.NewToken(), Now: t0, Deadline: t0.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	return job, ok
}

// TestClaimIndexesRequirementSets checks that a claim inspects one entry
// per requirement set, not per job, and continues across bounded script
// calls when the sets outnumber the budget.
func TestClaimIndexesRequirementSets(t *testing.T) {
	b, c, prefix := open(t)
	ctx := context.Background()
	saved := claimBudget
	claimBudget = 3
	t.Cleanup(func() { claimBudget = saved })

	for range 300 {
		mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"gpu": "nvenc"}))
	}
	for i := range 10 {
		mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"host": fmt.Sprint(i)}))
	}
	want := mustEnqueue(t, b, job("q", t0, map[string]string{"os": "linux"}))
	if heads := b.client.ZCard(ctx, prefix+"heads:q").Val(); heads != 12 {
		t.Fatalf("heads:q holds %d entries, want one per requirement set (12)", heads)
	}

	c.reset()
	got, ok := claimWith(t, b, map[string]string{"os": "linux"}, "q")
	if !ok || got.ID != want.ID {
		t.Fatalf("claimed %q %v, want %s", got.ID, ok, want.ID)
	}
	// 12 sets at 3 per call: the match is the 12th head, in the 4th call.
	if calls := c.scripts[b.scripts["claim"].Hash()]; calls != 4 {
		t.Fatalf("claim ran %d scripts, want 4", calls)
	}
	if heads := b.client.ZCard(ctx, prefix+"heads:q").Val(); heads != 11 {
		t.Fatalf("heads:q holds %d entries after the claim, want 11", heads)
	}
	if _, ok := claimWith(t, b, map[string]string{"os": "linux"}, "q"); ok {
		t.Fatal("claimed an incompatible job")
	}
	if got, ok := claimWith(t, b, map[string]string{"gpu": "nvenc"}, "q"); !ok || got.Requires["gpu"] != "nvenc" {
		t.Fatalf("gpu worker claimed %+v %v", got, ok)
	}
	if size := b.client.ZCard(ctx, prefix+"ready:"+sha1hex(`{"gpu":"nvenc"}`)+":q").Val(); size != 299 {
		t.Fatalf("gpu requirement set holds %d jobs, want 299", size)
	}
}

// TestClaimDropsStaleHeads checks that heads whose jobs vanished are
// removed rather than blocking their requirement set, even when there are
// more of them than one script call may inspect.
func TestClaimDropsStaleHeads(t *testing.T) {
	b, c, prefix := open(t)
	ctx := context.Background()
	saved := claimBudget
	claimBudget = 2
	t.Cleanup(func() { claimBudget = saved })
	labels := map[string]string{"gpu": "nvenc"}
	for range 5 {
		gone := mustEnqueue(t, b, job("q", t0.Add(-time.Minute), labels))
		b.client.Del(ctx, prefix+"job:"+gone.ID)
	}
	next := mustEnqueue(t, b, job("q", t0, labels))
	c.reset()
	got, ok := claimWith(t, b, labels, "q")
	if !ok || got.ID != next.ID {
		t.Fatalf("claimed %q %v, want %s", got.ID, ok, next.ID)
	}
	if calls := c.scripts[b.scripts["claim"].Hash()]; calls != 3 {
		t.Fatalf("claim ran %d scripts, want 3", calls)
	}
	for _, key := range []string{"heads:q", "queue:q", "state:pending"} {
		if n := b.client.ZCard(ctx, prefix+key).Val(); n != 0 {
			t.Fatalf("%s still holds %d entries", key, n)
		}
	}
}

// Repairing a requirement set must put its replacement back into the global
// queue order, including when the replacement sorts before the next head in
// the original batch or when repair spans script calls.
func TestClaimStaleHeadGlobalOrder(t *testing.T) {
	for _, budget := range []int{1, 2, 200} {
		for _, damage := range []string{"missing", "cancelled"} {
			for _, order := range []string{"other-first", "replacement-first", "tied"} {
				t.Run(fmt.Sprintf("budget=%d/%s/%s", budget, damage, order), func(t *testing.T) {
					b, c, prefix := open(t)
					ctx := context.Background()
					saved := claimBudget
					claimBudget = budget
					t.Cleanup(func() { claimBudget = saved })
					gpu := map[string]string{"gpu": "nvenc"}
					labels := map[string]string{"gpu": "nvenc", "os": "linux"}
					mustEnqueue(t, b, job("q", time.UnixMilli(-4000), map[string]string{"os": "windows"}))
					var stale []kiq.Job
					for _, ms := range []int64{-3000, -2500} {
						stale = append(stale, mustEnqueue(t, b, job("q", time.UnixMilli(ms), gpu)))
					}
					other := job("q", time.UnixMilli(-1000), map[string]string{"os": "linux"})
					other.ID = "a-other"
					replacement := job("q", time.UnixMilli(0), gpu)
					replacement.ID = "z-replacement"
					want := []string{other.ID, replacement.ID}
					switch order {
					case "replacement-first":
						replacement.RunAt = time.UnixMilli(-2000)
						want = []string{replacement.ID, other.ID}
					case "tied":
						replacement.RunAt = other.RunAt
					}
					mustEnqueue(t, b, replacement)
					mustEnqueue(t, b, other)
					// Complete migration and preload the script before injecting damage.
					claimWith(t, b, nil, "empty")
					for _, gone := range stale {
						if damage == "missing" {
							if err := b.client.Del(ctx, prefix+"job:"+gone.ID).Err(); err != nil {
								t.Fatal(err)
							}
						} else if _, err := b.Cancel(ctx, gone.ID, t0); err != nil {
							t.Fatal(err)
						}
					}
					if damage == "cancelled" {
						// Restore only stale pending indexes, leaving the cancelled hashes intact.
						sig := sha1hex(`{"gpu":"nvenc"}`)
						for _, gone := range stale {
							if err := b.client.ZAdd(ctx, prefix+"ready:"+sig+":q", redis.Z{
								Score: float64(gone.RunAt.UnixMilli()), Member: gone.ID,
							}).Err(); err != nil {
								t.Fatal(err)
							}
						}
						member := fmt.Sprintf("0%016d:%s:%s", 9007199254740991+stale[0].RunAt.UnixMilli(), stale[0].ID, sig)
						if err := b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: member}).Err(); err != nil {
							t.Fatal(err)
						}
					}
					c.reset()
					for _, id := range want {
						got, ok := claimWith(t, b, labels, "q")
						if !ok || got.ID != id || got.Attempt != 1 || got.State != kiq.StateActive {
							t.Fatalf("claimed %+v %v, want %s on attempt 1", got, ok, id)
						}
					}
					if budget <= 2 && c.scripts[b.scripts["claim"].Hash()] <= 2 {
						t.Fatal("stale heads bypassed the inspection budget")
					}
					if got, ok := claimWith(t, b, labels, "q"); ok {
						t.Fatalf("claimed stale, incompatible, or already leased job: %+v", got)
					}
					for _, gone := range stale {
						if damage == "cancelled" {
							got, err := b.Get(ctx, gone.ID)
							if err != nil || got.State != kiq.StateCancelled || got.Attempt != 0 {
								t.Fatalf("repair changed cancelled job: %+v %v", got, err)
							}
						}
						for _, key := range []string{"queue:q", "state:pending", "ready:" + sha1hex(`{"gpu":"nvenc"}`) + ":q"} {
							if n, err := b.client.ZCount(ctx, prefix+key, fmt.Sprint(gone.RunAt.UnixMilli()), fmt.Sprint(gone.RunAt.UnixMilli())).Result(); err != nil || n != 0 {
								t.Fatalf("%s still contains stale time: %d %v", key, n, err)
							}
						}
					}
				})
			}
		}
	}
}

// A malformed head must be discarded before using its parsed fields. Cover
// both continuations and a single call that has already removed a stale job:
// Redis would retain those earlier writes if a later Lua operation errored.
func TestClaimDropsMalformedHeads(t *testing.T) {
	for _, budget := range []int{2, 200} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			b, c, prefix := open(t)
			ctx := context.Background()
			saved := claimBudget
			claimBudget = budget
			t.Cleanup(func() { claimBudget = saved })
			gone := mustEnqueue(t, b, job("q", time.UnixMilli(-9007199254740991), map[string]string{"host": "gone"}))
			want := mustEnqueue(t, b, job("q", t0, nil))
			// Finish migration before injecting damage, then preload the script.
			claimWith(t, b, nil, "empty")
			if err := b.client.Del(ctx, prefix+"job:"+gone.ID).Err(); err != nil {
				t.Fatal(err)
			}
			for _, member := range []string{
				"", "-00000000000001:ghost:-", "00000000000000001", "00000000000000001:",
				"00000000000000001:ghost:", "00000000000000001::", "00000000000000001:ghost:bad",
				"00000000000000001:ghost:" + strings.Repeat("z", 40),
				"00000000000000001:ghost:-:extra", "09999999999999999:ghost:-",
				"20000000000000000:ghost:-", "malformed",
			} {
				if err := b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: member}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			c.reset()
			got, ok := claimWith(t, b, nil, "q")
			if !ok || got.ID != want.ID || got.Attempt != 1 || got.State != kiq.StateActive {
				t.Fatalf("claim past malformed heads: %+v %v", got, ok)
			}
			if budget == 2 && c.scripts[b.scripts["claim"].Hash()] <= 1 {
				t.Fatal("malformed heads bypassed the inspection budget")
			}
			if _, ok := claimWith(t, b, nil, "q"); ok {
				t.Fatal("claimed a job twice")
			}
			for _, key := range []string{"heads:q", "queue:q", "state:pending"} {
				if n, err := b.client.ZCard(ctx, prefix+key).Result(); err != nil || n != 0 {
					t.Fatalf("%s after cleanup: %d %v", key, n, err)
				}
			}
		})
	}
}

// Layout 2 may already have complete ready indexes, but its heads still
// need re-encoding. Rebuild before claiming so mixed encodings cannot change
// ordering, even across the epoch or when two sets have equal run times.
func TestUpgradeTimestampHeads(t *testing.T) {
	b, _, prefix := open(t)
	ctx := context.Background()
	var jobs []kiq.Job
	labels := map[string]string{}
	for i, at := range []int64{-100, -2, -2, -1, 0, 1} {
		key := fmt.Sprintf("set%d", i)
		labels[key] = "yes"
		jobs = append(jobs, mustEnqueue(t, b, job("q", time.UnixMilli(at), map[string]string{key: "yes"})))
	}
	if err := b.client.Del(ctx, prefix+"heads:q").Err(); err != nil {
		t.Fatal(err)
	}
	for _, j := range jobs {
		requires, err := json.Marshal(j.Requires)
		if err != nil {
			t.Fatal(err)
		}
		legacy := fmt.Sprintf("%016d:%s:%s", j.RunAt.UnixMilli(), j.ID, sha1hex(string(requires)))
		if err := b.client.ZAdd(ctx, prefix+"heads:q", redis.Z{Member: legacy}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.client.Set(ctx, prefix+"layout", "2", 0).Err(); err != nil {
		t.Fatal(err)
	}
	upgraded, _ := reopen(t, prefix)
	if err := upgraded.ensureLayout(ctx); err != nil {
		t.Fatal(err)
	}
	if heads, err := b.client.ZRange(ctx, prefix+"heads:q", 0, -1).Result(); err != nil || len(heads) != len(jobs) {
		t.Fatalf("upgraded heads: %v %v", heads, err)
	} else {
		for _, head := range heads {
			stamp, _, _ := strings.Cut(head, ":")
			if len(stamp) != 17 {
				t.Fatalf("legacy head survived: %s", head)
			}
		}
	}
	for _, j := range jobs {
		got, ok := claimWith(t, upgraded, labels, "q")
		if !ok || got.ID != j.ID {
			t.Fatalf("claim after upgrade: %+v %v, want %s", got, ok, j.ID)
		}
	}
}

// TestFilteredListIsBounded lists a small queue among many jobs of another
// queue in the same state and checks that pages read only their own jobs.
func TestFilteredListIsBounded(t *testing.T) {
	b, c, _ := open(t)
	ctx := context.Background()
	pipe := b.client.Pipeline()
	for range 3000 {
		j := job("big", t0.Add(time.Hour), nil)
		args := append([]any{b.prefix, j.ID, "", string(j.State), j.Queue, ms(j.RunAt), ms(j.CreatedAt)}, encodeJob(j)...)
		b.scripts["enqueue"].Run(ctx, pipe, b.route, args...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	var want []string
	for range 3 {
		want = append(want, mustEnqueue(t, b, job("small", t0.Add(2*time.Hour), nil)).ID)
	}
	if _, err := b.List(ctx, backend.ListQuery{State: kiq.StateScheduled, Limit: 1}); err != nil {
		t.Fatal(err)
	}
	c.reset()
	var got []string
	cursor := ""
	for {
		list, err := b.List(ctx, backend.ListQuery{State: kiq.StateScheduled, Queue: "small", Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range list.Jobs {
			got = append(got, j.ID)
		}
		if list.NextCursor == "" {
			break
		}
		cursor = list.NextCursor
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("listed %v, want %v", got, want)
	}
	if reads := c.commands["hgetall"]; reads != 3 {
		t.Fatalf("listing 3 jobs read %d job hashes", reads)
	}
	if total := c.commands["zrange"] + c.commands["hgetall"]; total > 6 {
		t.Fatalf("listing 3 jobs in 2 pages took %d commands: %v", total, c.commands)
	}
}

// TestUpgradeLayout strips the indexes an earlier layout lacked and checks
// that a new backend rebuilds them before claiming or listing.
func TestUpgradeLayout(t *testing.T) {
	b, _, prefix := open(t)
	ctx := context.Background()
	gpu := map[string]string{"gpu": "nvenc"}
	for range 3 {
		mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"host": "other"}))
	}
	pending := mustEnqueue(t, b, job("q", t0, gpu))
	finished := mustEnqueue(t, b, job("done", t0.Add(-time.Hour), nil))
	claimed, ok := claimWith(t, b, nil, "done")
	if !ok || claimed.ID != finished.ID {
		t.Fatalf("claimed %q %v", claimed.ID, ok)
	}
	if err := b.Complete(ctx, backend.LeaseRef{JobID: claimed.ID, LeaseID: claimed.LeaseID}, t0); err != nil {
		t.Fatal(err)
	}
	if err := b.client.Set(ctx, prefix+"layout", "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"heads:*", "ready:*", "qstate:*"} {
		keys := b.client.Keys(ctx, prefix+pattern).Val()
		if len(keys) == 0 {
			t.Fatalf("no %s keys to strip", pattern)
		}
		b.client.Del(ctx, keys...)
	}

	upgraded, _ := reopen(t, prefix)
	list, err := upgraded.List(ctx, backend.ListQuery{State: kiq.StateCompleted, Queue: "done", Limit: 10})
	if err != nil || len(list.Jobs) != 1 || list.Jobs[0].ID != finished.ID {
		t.Fatalf("completed jobs of done after upgrade: %+v %v", list, err)
	}
	got, ok := claimWith(t, upgraded, gpu, "q")
	if !ok || got.ID != pending.ID {
		t.Fatalf("claimed %q %v after upgrade, want %s", got.ID, ok, pending.ID)
	}
	if version := upgraded.client.Get(ctx, prefix+"layout").Val(); version != layoutVersion {
		t.Fatalf("layout %q, want %q", version, layoutVersion)
	}
}

// afterClaim calls fn once, after the first claim script call succeeds.
type afterClaim struct {
	hash string
	once sync.Once
	fn   func()
}

func (a *afterClaim) DialHook(next redis.DialHook) redis.DialHook { return next }

func (a *afterClaim) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if args := cmd.Args(); err == nil && len(args) > 1 && fmt.Sprint(args[1]) == a.hash {
			a.once.Do(a.fn)
		}
		return err
	}
}

func (a *afterClaim) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// TestClaimContinuationRechecksPause pauses a queue, through another
// backend sharing the prefix, between the bounded script calls of one
// claim. The continuation must skip the paused queue and claim from the
// next listed one, leaving the paused queue's matching job pending.
func TestClaimContinuationRechecksPause(t *testing.T) {
	b, c, prefix := open(t)
	ctx := context.Background()
	saved := claimBudget
	claimBudget = 3
	t.Cleanup(func() { claimBudget = saved })
	linux := map[string]string{"os": "linux"}
	for i := range 6 {
		mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"host": fmt.Sprint(i)}))
	}
	held := mustEnqueue(t, b, job("q", t0, linux))
	want := mustEnqueue(t, b, job("r", t0, linux))

	other, _ := reopen(t, prefix)
	// Load the script, so the claim below makes no NOSCRIPT round trip.
	if _, ok := claimWith(t, b, linux, "empty"); ok {
		t.Fatal("claimed from an empty queue")
	}
	hook := &afterClaim{hash: b.scripts["claim"].Hash(), fn: func() {
		if _, err := other.PauseQueue(ctx, "q", t0); err != nil {
			t.Error(err)
		}
	}}
	b.client.(*redis.Client).AddHook(hook)
	c.reset()
	got, ok := claimWith(t, b, linux, "q", "r")
	if !ok || got.ID != want.ID {
		t.Fatalf("claimed %q %v, want %s from the unpaused queue", got.ID, ok, want.ID)
	}
	// The first call inspected three of q's seven heads and returned a
	// continuation; the second found q paused and claimed from r.
	if calls := c.scripts[b.scripts["claim"].Hash()]; calls != 2 {
		t.Fatalf("claim ran %d scripts, want 2", calls)
	}
	if job, err := b.Get(ctx, held.ID); err != nil || job.State != kiq.StatePending || job.Attempt != 0 {
		t.Fatalf("paused queue's job: %+v %v", job, err)
	}
	if _, err := other.ResumeQueue(ctx, "q", t0); err != nil {
		t.Fatal(err)
	}
	if got, ok := claimWith(t, b, linux, "q", "r"); !ok || got.ID != held.ID {
		t.Fatalf("claimed %q %v after resume, want %s", got.ID, ok, held.ID)
	}
}

// TestPausedQueueIsNotScanned checks that a claim skips a paused queue in
// the same script call, without inspecting or rewriting its indexes.
func TestPausedQueueIsNotScanned(t *testing.T) {
	b, c, prefix := open(t)
	ctx := context.Background()
	saved := claimBudget
	claimBudget = 2
	t.Cleanup(func() { claimBudget = saved })
	for i := range 10 {
		mustEnqueue(t, b, job("q", t0.Add(-time.Hour), map[string]string{"host": fmt.Sprint(i)}))
	}
	want := mustEnqueue(t, b, job("r", t0, nil))
	if _, err := b.PauseQueue(ctx, "q", t0); err != nil {
		t.Fatal(err)
	}
	before := b.client.ZRange(ctx, prefix+"heads:q", 0, -1).Val()
	c.reset()
	got, ok := claimWith(t, b, map[string]string{"host": "0"}, "q", "r")
	if !ok || got.ID != want.ID {
		t.Fatalf("claimed %q %v, want %s", got.ID, ok, want.ID)
	}
	if calls := c.scripts[b.scripts["claim"].Hash()]; calls != 1 {
		t.Fatalf("claim ran %d scripts past a paused queue, want 1", calls)
	}
	if after := b.client.ZRange(ctx, prefix+"heads:q", 0, -1).Val(); strings.Join(after, ",") != strings.Join(before, ",") {
		t.Fatalf("heads of the paused queue changed: %v -> %v", before, after)
	}
}
