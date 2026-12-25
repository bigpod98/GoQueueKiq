package redisbackend

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// lister pages through a listing and returns the IDs and cursors it saw.
func lister(t *testing.T, list func(context.Context, backend.ListQuery) (kiq.JobList, error), query backend.ListQuery) (ids, cursors []string) {
	t.Helper()
	for {
		page, err := list(t.Context(), query)
		if err != nil {
			t.Fatal(err)
		}
		// Only the last page may be empty, after trailing stale entries.
		if len(page.Jobs) == 0 && page.NextCursor != "" {
			t.Fatalf("empty page at cursor %q continues at %q", query.Cursor, page.NextCursor)
		}
		for _, j := range page.Jobs {
			ids = append(ids, j.ID)
		}
		if page.NextCursor == "" {
			return ids, cursors
		}
		cursors = append(cursors, page.NextCursor)
		query.Cursor = page.NextCursor
	}
}

// TestListStaleEntries mixes jobs with index entries whose job is missing or
// in another state, as out-of-band changes leave, before, between, and after
// the jobs where a page ends. Cursors follow the last entry a page consumed,
// so every job is listed once and no page before the last is empty.
func TestListStaleEntries(t *testing.T) {
	for _, queue := range []string{"", "q"} {
		t.Run("queue="+queue, func(t *testing.T) {
			b, c, prefix := open(t)
			ctx := t.Context()
			done := mustEnqueue(t, b, job("other", t0, nil))
			if _, err := b.Cancel(ctx, done.ID, t0); err != nil {
				t.Fatal(err)
			}
			index := prefix + "state:pending"
			if queue != "" {
				index = b.queueIndex(kiq.StatePending, queue)
			}
			// j is a job with 10 KiB of args, g a missing one, and s one in
			// another state. A set holds a single s.
			const layout = "gjjgsjgggggggjjjg"
			var want []string
			for i, kind := range layout {
				at := t0.Add(time.Duration(i-len(layout)) * time.Second)
				id := fmt.Sprintf("ghost-%d", i)
				switch kind {
				case 'j':
					j := job("q", at, nil)
					j.Args = stringArgs(10 << 10)
					id = mustEnqueue(t, b, j).ID
					want = append(want, id)
				case 's':
					id = done.ID
				}
				if err := b.client.ZAdd(ctx, index, redis.Z{Score: float64(at.UnixMilli()), Member: id}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			for _, test := range []struct {
				limit, maxBytes int
				cursors         string
			}{
				// Two jobs fit: a page also consumes the stale entries up to
				// the next job, which starts the following page.
				{500, 25 << 10, "[5 14]"},
				// The first job of a page is listed whatever its size.
				{500, 1, "[2 5 13 14 15]"},
				// The limit counts entries; windows holding only stale ones
				// continue instead of ending the page.
				{2, 0, "[2 4 6 14 16]"},
				{1, 1, "[2 3 6 14 15 16]"},
				{500, 0, "[]"},
			} {
				c.reset()
				ids, cursors := lister(t, b.List, backend.ListQuery{State: kiq.StatePending, Queue: queue, Limit: test.limit, MaxBytes: test.maxBytes})
				if !slices.Equal(ids, want) || fmt.Sprint(cursors) != test.cursors {
					t.Errorf("limit %d, budget %d: cursors %v, want %s; listed %v, want %v", test.limit, test.maxBytes, cursors, test.cursors, ids, want)
				}
				if reads := c.commands["hgetall"]; reads != len(want) {
					t.Errorf("limit %d, budget %d: loaded %d job hashes for %d jobs", test.limit, test.maxBytes, reads, len(want))
				}
			}
		})
	}
}

func TestListSkipsStaleQueueMembership(t *testing.T) {
	b, c, _ := open(t)
	ctx := t.Context()
	other := mustEnqueue(t, b, job("other", t0.Add(-time.Hour), nil))
	want := mustEnqueue(t, b, job("q", t0, nil))
	index := b.queueIndex(kiq.StatePending, "q")
	if err := b.client.ZAdd(ctx, index, redis.Z{Score: float64(other.RunAt.UnixMilli()), Member: other.ID}).Err(); err != nil {
		t.Fatal(err)
	}
	c.reset()
	page, err := b.List(ctx, backend.ListQuery{State: kiq.StatePending, Queue: "q", Limit: 1, MaxBytes: 1})
	if err != nil || len(page.Jobs) != 1 || page.Jobs[0].ID != want.ID || page.NextCursor != "" {
		t.Fatalf("filtered page: %+v, %v", page, err)
	}
	if reads := c.commands["hgetall"]; reads != 1 {
		t.Fatalf("loaded %d job hashes, want only the matching job", reads)
	}
}

// TestListEscapedArgsBetweenStaleEntries lists args that grow sixfold as
// JSON, so the engine shortens the page the backend loaded and asks again
// with a smaller limit. The stale entries that limit covers must not cost
// jobs or produce empty pages.
func TestListEscapedArgsBetweenStaleEntries(t *testing.T) {
	b, _, prefix := open(t)
	engine := server.NewEngine(server.Config{Backend: b, ListBytes: 100 << 10})
	var want []string
	for i := range 12 {
		at := t0.Add(time.Duration(i-12) * time.Second)
		if i%3 != 1 {
			ghost := redis.Z{Score: float64(at.UnixMilli()), Member: fmt.Sprintf("ghost-%d", i)}
			if err := b.client.ZAdd(t.Context(), prefix+"state:pending", ghost).Err(); err != nil {
				t.Fatal(err)
			}
			continue
		}
		j := job("q", at, nil)
		j.Args = json.RawMessage(`"` + strings.Repeat("<", 10<<10) + `"`)
		want = append(want, mustEnqueue(t, b, j).ID)
	}
	if ids, cursors := lister(t, engine.List, backend.ListQuery{State: kiq.StatePending}); !slices.Equal(ids, want) || len(cursors) != 3 {
		t.Fatalf("listed %v with cursors %v, want one job on each page: %v", ids, cursors, want)
	}
}

// TestListLoadsOnlyItsBudget checks that a page reads only the jobs it
// returns, including jobs whose size is in damaged metadata, and allocates
// in proportion to its budget rather than to the jobs within its limit.
func TestListLoadsOnlyItsBudget(t *testing.T) {
	const budget = 1 << 20
	for _, field := range []string{"args", "progress"} {
		t.Run(field, func(t *testing.T) {
			b, c, prefix := open(t)
			ctx := t.Context()
			value := string(stringArgs(64 << 10))
			if field == "progress" {
				value = `{"message":` + value + `}`
			}
			pipe := b.client.Pipeline()
			for range server.MaxListLimit {
				pipe.HSet(ctx, prefix+"job:"+mustEnqueue(t, b, job("q", t0, nil)).ID, field, value)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			engine := server.NewEngine(server.Config{Backend: b, ListBytes: budget})
			c.reset()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			list, err := engine.List(ctx, backend.ListQuery{State: kiq.StatePending, Limit: server.MaxListLimit})
			runtime.ReadMemStats(&after)
			if err != nil || len(list.Jobs) != 15 || list.NextCursor != "15" {
				t.Fatalf("List: %d jobs, cursor %q, %v", len(list.Jobs), list.NextCursor, err)
			}
			if reads := c.commands["hgetall"]; reads != 15 {
				t.Fatalf("a page of 15 jobs loaded %d", reads)
			}
			// A full page would read 32 MiB and decode it into another copy.
			if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 8*budget {
				t.Fatalf("a page of %d MiB allocated %d MiB", budget>>20, allocated>>20)
			}
		})
	}
}

// BenchmarkListMaxSizeJobs lists 500 jobs of the maximum args size through
// the engine's default budget. B/op is everything kiqd allocated for the
// page, including reading the replies.
func BenchmarkListMaxSizeJobs(b *testing.B) {
	store, _, prefix := open(b)
	ctx := b.Context()
	args := stringArgs(kiq.DefaultArgsLimit)
	for range server.MaxListLimit {
		// Setting args afterwards keeps them out of the enqueue receipts.
		j := mustEnqueue(b, store, job("q", t0, nil))
		if err := store.client.HSet(ctx, prefix+"job:"+j.ID, "args", args).Err(); err != nil {
			b.Fatal(err)
		}
	}
	engine := server.NewEngine(server.Config{Backend: store})
	b.ReportAllocs()
	for b.Loop() {
		list, err := engine.List(ctx, backend.ListQuery{State: kiq.StatePending, Limit: server.MaxListLimit})
		if err != nil || len(list.Jobs) != 15 || list.NextCursor != "15" {
			b.Fatalf("List: %d jobs, cursor %q, %v", len(list.Jobs), list.NextCursor, err)
		}
	}
}

// BenchmarkListSmallJobs lists a full page that no byte budget shortens.
func BenchmarkListSmallJobs(b *testing.B) {
	store, _, _ := open(b)
	for range server.MaxListLimit {
		mustEnqueue(b, store, job("q", t0, nil))
	}
	engine := server.NewEngine(server.Config{Backend: store})
	b.ReportAllocs()
	for b.Loop() {
		list, err := engine.List(b.Context(), backend.ListQuery{State: kiq.StatePending, Limit: server.MaxListLimit})
		if err != nil || len(list.Jobs) != server.MaxListLimit || list.NextCursor != "" {
			b.Fatalf("List: %d jobs, cursor %q, %v", len(list.Jobs), list.NextCursor, err)
		}
	}
}

// BenchmarkSummaries measures the Redis snapshots behind /metrics for a
// growing number of known queue names, half of them with a pending job.
func BenchmarkSummaries(b *testing.B) {
	for _, count := range []int{10, 1_000, 10_000} {
		store, _, _ := open(b)
		pipe := store.client.Pipeline()
		for i := range count {
			name := fmt.Sprintf("media.profile-%06d", i)
			pipe.SAdd(b.Context(), store.prefix+"queues", name)
			if i%2 == 0 {
				j := job(name, t0, nil)
				values := append([]any{store.prefix, j.ID, "", string(j.State), j.Queue, ms(j.RunAt), ms(j.CreatedAt)}, encodeJob(j)...)
				store.scripts["enqueue"].Eval(b.Context(), pipe, store.route, values...)
			}
		}
		if _, err := pipe.Exec(b.Context()); err != nil {
			b.Fatal(err)
		}
		// Finish the one-time layout check outside the measurements.
		if err := store.ensureLayout(b.Context()); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("queues=%d", count), func(b *testing.B) {
			for b.Loop() {
				queues, err := store.Queues(b.Context(), t0)
				if err != nil || len(queues) != count {
					b.Fatalf("Queues: %d %v", len(queues), err)
				}
			}
		})
		b.Run(fmt.Sprintf("stats/queues=%d", count), func(b *testing.B) {
			for b.Loop() {
				if _, err := store.Stats(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
