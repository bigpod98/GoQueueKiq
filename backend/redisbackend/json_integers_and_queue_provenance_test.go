package redisbackend_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestStoredJSONIntegerSyntaxBeforeClaim(t *testing.T) {
	cases := []struct {
		field, value string
		valid        bool
	}{
		{"lastError", `{"code":"old","attempt":1e0,"atMs":1000}`, false},
		{"lastError", `{"attempt":1.0}`, false},
		{"lastError", `{"atMs":1e3}`, false},
		{"lastError", `{"atMs":1000.0}`, false},
		{"progress", `{"updatedAtMs":1e3}`, false},
		{"progress", `{"updatedAtMs":1000.0}`, false},
		{"lastDeferral", `{"atMs":1e3}`, false},
		{"lastDeferral", `{"atMs":1000.0}`, false},
		{"lastError", `{"attempt":1e0,"attempt":1}`, false},
		{"lastError", `{"attempt":1,"attempt":1e0}`, false},
		{"lastError", `{"att\u0065mpt":1.0}`, false},
		{"lastError", `{"ATTEMPT":1e0}`, false},
		{"lastError", `{"attempt":1e0,"att\u0065mpt":1}`, false},
		{"lastError", `{"atMs":9007199254740991.1}`, false},
		{"lastError", `{"atMs":9007199254740992}`, false},
		{"lastError", `{"atMs":9223372036854775808}`, false},
		{"progress", `{"fraction":0.5,"updatedAtMs":-9007199254740991}`, true},
		{"lastError", `{"att\u0065mpt":1,"ATMS":9007199254740991,"message":"quote: \"; slash: \\"}`, true},
		{"lastDeferral", `{"at\u004ds":-1000}`, true},
	}
	for i, tc := range cases {
		t.Run(fmt.Sprintf("%s/%d", tc.field, i), func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := context.Background()
			bad := enqueue(t, b, newJob("q", "", t0.Add(-time.Second)))
			healthy := enqueue(t, b, newJob("q", "", t0))
			if err := raw.HSet(ctx, prefix+"job:"+bad.ID, tc.field, tc.value).Err(); err != nil {
				t.Fatal(err)
			}
			before, err := raw.HGetAll(ctx, prefix+"job:"+bad.ID).Result()
			if err != nil {
				t.Fatal(err)
			}
			got := claim(t, b, "q", t0)
			if tc.valid {
				if got.ID != bad.ID {
					t.Fatalf("valid metadata quarantined: got %s", got.ID)
				}
				if _, err := b.Get(ctx, bad.ID); err != nil {
					t.Fatalf("leased job cannot decode: %v", err)
				}
				return
			}
			if got.ID != healthy.ID {
				t.Fatalf("claimed corrupt job %s", got.ID)
			}
			after, err := raw.HGetAll(ctx, prefix+"job:"+bad.ID).Result()
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("partial hash mutation: before=%v after=%v err=%v", before, after, err)
			}
			if !raw.HExists(ctx, prefix+"quarantine", bad.ID).Val() {
				t.Fatal("missing quarantine marker")
			}
			if n := raw.ZCard(ctx, prefix+"queue:q").Val(); n != 0 {
				t.Fatalf("pending index retains %d jobs", n)
			}
			stats, err := b.Stats(ctx)
			if err != nil || stats.Processed != 0 || stats.Failed != 0 || stats.States[kiq.StateActive] != 1 {
				t.Fatalf("partial counters/indexes: %+v %v", stats, err)
			}
		})
	}
}

func TestCorruptQueueProvenance(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, state := range []kiq.State{kiq.StatePending, kiq.StateActive, kiq.StateScheduled, kiq.StateRetrying, kiq.StateDeferred} {
			for _, mutation := range []string{"missing", "changed", "requires"} {
				t.Run(fmt.Sprintf("legacy=%v/%s/%s", legacy, state, mutation), func(t *testing.T) {
					b, raw, prefix := open(t)
					defer b.Close()
					ctx := context.Background()
					job := newJob("q", "unique", t0.Add(-time.Second))
					job.Requires = map[string]string{"gpu": "yes"}
					if state != kiq.StateActive {
						job.State = state
					}
					if state == kiq.StateScheduled || state == kiq.StateRetrying || state == kiq.StateDeferred {
						job.RunAt = t0.Add(time.Minute)
					}
					bad := enqueue(t, b, job)
					if state == kiq.StateActive {
						var ok bool
						var err error
						bad, ok, err = b.Claim(ctx, backend.Claim{Queues: []string{"q"}, Labels: job.Requires, WorkerID: "w", LeaseID: "lease", Now: t0, Deadline: t0.Add(time.Minute)})
						if err != nil || !ok {
							t.Fatalf("seed claim: %v %v", ok, err)
						}
					}
					if legacy {
						if err := raw.Del(ctx, prefix+"indexmeta:"+bad.ID).Err(); err != nil {
							t.Fatal(err)
						}
						if err := raw.Set(ctx, prefix+"layout", "3", 0).Err(); err != nil {
							t.Fatal(err)
						}
						// Use a fresh process: layout 3 must be upgraded before Tick too.
						b = redisbackend.New(raw, redisbackend.Options{Prefix: prefix})
					}
					switch mutation {
					case "missing":
						if err := raw.HDel(ctx, prefix+"job:"+bad.ID, "queue").Err(); err != nil {
							t.Fatal(err)
						}
					case "changed":
						if err := raw.HSet(ctx, prefix+"job:"+bad.ID, "queue", "wrong").Err(); err != nil {
							t.Fatal(err)
						}
					case "requires":
						if err := raw.HSet(ctx, prefix+"job:"+bad.ID, "requires", "invalid").Err(); err != nil {
							t.Fatal(err)
						}
					}
					if state == kiq.StatePending {
						healthy := enqueue(t, b, newJob("q", "", t0))
						if got := claim(t, b, "q", t0); got.ID != healthy.ID {
							t.Fatalf("claimed %s", got.ID)
						}
					} else {
						result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute), Limit: 1})
						if err != nil || result.Expired != 0 || result.Promoted != 0 {
							t.Fatalf("quarantine tick: %+v %v", result, err)
						}
					}
					if !raw.HExists(ctx, prefix+"quarantine", bad.ID).Val() {
						t.Fatal("missing quarantine")
					}
					index := prefix + "qstate:" + string(state) + ":q"
					if state == kiq.StatePending {
						index = prefix + "queue:q"
					}
					if raw.ZScore(ctx, index, bad.ID).Err() == nil {
						t.Fatalf("orphan retained in %s", index)
					}
					if raw.ZScore(ctx, prefix+"state:"+string(state), bad.ID).Err() == nil {
						t.Fatal("global orphan retained")
					}
					list, err := b.List(ctx, backend.ListQuery{State: state, Queue: "q", Limit: 10})
					if err != nil || len(list.Jobs) != 0 {
						t.Fatalf("queue-filtered list: %+v %v", list, err)
					}
					if state == kiq.StatePending {
						if n := raw.ZCard(ctx, prefix+"heads:q").Val(); n != 0 {
							t.Fatalf("orphan heads: %d", n)
						}
					}
					if raw.Exists(ctx, prefix+"unique:unique").Val() != 0 {
						t.Fatal("quarantined job retained uniqueness")
					}
				})
			}
		}
	}
}

func TestUpgradeCleansLegacyQuarantineQueueEntry(t *testing.T) {
	b, raw, prefix := open(t)
	defer b.Close()
	ctx := context.Background()
	enqueue(t, b, newJob("q", "", t0))
	bad := claim(t, b, "q", t0)
	// Reproduce the old cleanup result: the raw job is retained, the global
	// active index is gone, and the queue index is still pointing at the job.
	if err := raw.HDel(ctx, prefix+"job:"+bad.ID, "queue").Err(); err != nil {
		t.Fatal(err)
	}
	if err := raw.Del(ctx, prefix+"indexmeta:"+bad.ID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := raw.ZRem(ctx, prefix+"state:active", bad.ID).Err(); err != nil {
		t.Fatal(err)
	}
	if err := raw.HSet(ctx, prefix+"quarantine", bad.ID, "old quarantine").Err(); err != nil {
		t.Fatal(err)
	}
	if err := raw.Set(ctx, prefix+"layout", "3", 0).Err(); err != nil {
		t.Fatal(err)
	}
	upgraded := redisbackend.New(raw, redisbackend.Options{Prefix: prefix})
	list, err := upgraded.List(ctx, backend.ListQuery{State: kiq.StateActive, Queue: "q", Limit: 10})
	if err != nil || len(list.Jobs) != 0 {
		t.Fatalf("legacy orphan list: %+v %v", list, err)
	}
	if n := raw.ZCard(ctx, prefix+"qstate:active:q").Val(); n != 0 {
		t.Fatalf("legacy queue orphan count %d", n)
	}
	if !raw.HExists(ctx, prefix+"quarantine", bad.ID).Val() {
		t.Fatal("lost quarantine record")
	}
}
