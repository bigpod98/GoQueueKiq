package redisbackend_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestJSONStringControlBytesBeforeClaim(t *testing.T) {
	ctx := context.Background()
	// Exercise every forbidden byte in every stored JSON string path. Include
	// backslash parity and quoted strings so the scanner cannot skip a control.
	for _, field := range []string{"lastError", "lastDeferral", "progress", "requires", "args"} {
		for _, path := range []string{"name", "value", "after-backslash", "after-escaped-backslash"} {
			t.Run(field+"/"+path, func(t *testing.T) {
				b, raw, prefix := open(t)
				defer b.Close()
				var bad []kiq.Job
				originals := map[string]map[string]string{}
				for control := byte(0); control < 32; control++ {
					name, value := "message", string([]byte{control})
					switch path {
					case "name":
						name, value = "m"+value, "text"
					case "after-backslash":
						value = `\` + value
					case "after-escaped-backslash":
						value = `\\` + value
					}
					payload := `{"` + name + `":"` + value + `"}`
					if field == "args" {
						payload = `{"nested":[` + payload + `]}`
					}
					job := newJob("q", "", t0.Add(-time.Second))
					job.ID = fmt.Sprintf("bad-%02d", control)
					bad = append(bad, enqueue(t, b, job))
					if err := raw.HSet(ctx, prefix+"job:"+job.ID, field, payload).Err(); err != nil {
						t.Fatal(err)
					}
					var err error
					originals[job.ID], err = raw.HGetAll(ctx, prefix+"job:"+job.ID).Result()
					if err != nil {
						t.Fatal(err)
					}
				}
				if field == "requires" {
					// Rebuild legacy indexes from the damaged representation.
					// This makes the requirement signature match the raw JSON,
					// so provenance mismatch cannot mask a string-parser bug.
					keys := []string{prefix + "heads:q", prefix + "ready:-:q"}
					for _, job := range bad {
						keys = append(keys, prefix+"indexmeta:"+job.ID)
					}
					if err := raw.Del(ctx, keys...).Err(); err != nil {
						t.Fatal(err)
					}
					if err := raw.Set(ctx, prefix+"layout", "3", 0).Err(); err != nil {
						t.Fatal(err)
					}
					b = redisbackend.New(raw, redisbackend.Options{Prefix: prefix})
				}
				healthy := enqueue(t, b, newJob("q", "", t0))
				if got := claim(t, b, "q", t0); got.ID != healthy.ID {
					t.Fatalf("claimed %s", got.ID)
				}
				for _, job := range bad {
					after, err := raw.HGetAll(ctx, prefix+"job:"+job.ID).Result()
					if err != nil || !reflect.DeepEqual(after, originals[job.ID]) {
						t.Fatalf("partial mutation %s: %v", job.ID, err)
					}
					if !raw.HExists(ctx, prefix+"quarantine", job.ID).Val() {
						t.Fatalf("missing quarantine %s", job.ID)
					}
				}
				if n := raw.ZCard(ctx, prefix+"queue:q").Val(); n != 0 {
					t.Fatalf("pending index count %d", n)
				}
				stats, err := b.Stats(ctx)
				if err != nil || stats.States[kiq.StateActive] != 1 || stats.Processed != 0 || stats.Failed != 0 {
					t.Fatalf("partial counters/indexes: %+v %v", stats, err)
				}
			})
		}
	}
	// Actual escaped controls (including NUL), backslashes, quotes, and escaped
	// names must still decode and claim. Requirements need matching labels.
	for _, field := range []string{"lastError", "lastDeferral", "progress", "requires", "args"} {
		t.Run(field+"/escaped-valid", func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			value := "\"\\/\b\f\n\r\t\x00\x1f" + strings.Repeat(`\\"`, 3)
			payload, err := json.Marshal(map[string]string{"message": value})
			if err != nil {
				t.Fatal(err)
			}
			payload = []byte(strings.Replace(string(payload), "message", `m\u0065ssage`, 1))
			job := newJob("q", "", t0)
			labels := map[string]string{}
			if field == "requires" {
				job.Requires = map[string]string{"message": value}
				labels = job.Requires
			}
			stored := enqueue(t, b, job)
			if err := raw.HSet(ctx, prefix+"job:"+stored.ID, field, string(payload)).Err(); err != nil {
				t.Fatal(err)
			}
			// The requirement signature must match the seeded index; use the exact
			// original encoding there, and test escaped keys in the other paths.
			if field == "requires" {
				payload, _ = json.Marshal(job.Requires)
				if err := raw.HSet(ctx, prefix+"job:"+stored.ID, field, string(payload)).Err(); err != nil {
					t.Fatal(err)
				}
			}
			got, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, Labels: labels, LeaseID: "valid", WorkerID: "w", Now: t0, Deadline: t0.Add(time.Minute)})
			if err != nil || !ok || got.ID != stored.ID {
				t.Fatalf("escaped JSON rejected: %+v %v %v", got, ok, err)
			}
			if _, err := b.Get(ctx, stored.ID); err != nil {
				t.Fatalf("claimed job cannot decode: %v", err)
			}
		})
	}
}

func TestEveryWriterMigratesBeforeLegacyMutation(t *testing.T) {
	ctx := context.Background()
	at := t0.Add(time.Second)
	later := t0.Add(time.Hour)
	cases := []struct {
		name  string
		state kiq.State
		call  func(backend.Backend, kiq.Job) error
	}{
		{"heartbeat", kiq.StateActive, func(b backend.Backend, j kiq.Job) error {
			_, err := b.Heartbeat(ctx, ref(j), at, at.Add(time.Minute), nil)
			return err
		}},
		{"complete", kiq.StateActive, func(b backend.Backend, j kiq.Job) error { return b.Complete(ctx, ref(j), at) }},
		{"fail", kiq.StateActive, func(b backend.Backend, j kiq.Job) error {
			_, err := b.Fail(ctx, ref(j), backend.Failure{Now: at, RetryAt: &later, Error: kiq.JobError{Code: "retry", At: at}})
			return err
		}},
		{"defer", kiq.StateActive, func(b backend.Backend, j kiq.Job) error {
			_, err := b.Defer(ctx, ref(j), backend.Deferral{Now: at, RunAt: later, Reason: kiq.Deferral{Code: "wait", At: at}})
			return err
		}},
		{"cancel-active", kiq.StateActive, func(b backend.Backend, j kiq.Job) error { _, err := b.Cancel(ctx, j.ID, at); return err }},
		{"cancel-pending", kiq.StatePending, func(b backend.Backend, j kiq.Job) error { _, err := b.Cancel(ctx, j.ID, at); return err }},
		{"cancel-scheduled", kiq.StateScheduled, func(b backend.Backend, j kiq.Job) error { _, err := b.Cancel(ctx, j.ID, at); return err }},
		{"retry", kiq.StateDead, func(b backend.Backend, j kiq.Job) error { _, err := b.Retry(ctx, j.ID, at); return err }},
		{"delete", kiq.StateCompleted, func(b backend.Backend, j kiq.Job) error { return b.Delete(ctx, j.ID) }},
		{"enqueue", kiq.StateActive, func(b backend.Backend, j kiq.Job) error { _, _, err := b.Enqueue(ctx, newJob("q", "", t0)); return err }},
		{"pause", kiq.StateActive, func(b backend.Backend, j kiq.Job) error { _, err := b.PauseQueue(ctx, "q", at); return err }},
		{"resume", kiq.StateActive, func(b backend.Backend, j kiq.Job) error { _, err := b.ResumeQueue(ctx, "q", at); return err }},
		{"record-worker", kiq.StateActive, func(b backend.Backend, j kiq.Job) error {
			return b.RecordWorker(ctx, kiq.WorkerInfo{WorkerID: "w", LastSeen: at})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seed, raw, prefix := open(t)
			defer seed.Close()
			job := newJob("q", "", t0)
			if tc.state != kiq.StateActive {
				job.State = tc.state
			}
			if job.State.Terminal() {
				finished := t0
				job.FinishedAt = &finished
			}
			if tc.state == kiq.StateScheduled {
				job.RunAt = later
			}
			stored := enqueue(t, seed, job)
			if tc.state == kiq.StateActive {
				stored = claim(t, seed, "q", t0)
			}
			if err := raw.Del(ctx, prefix+"indexmeta:"+stored.ID).Err(); err != nil {
				t.Fatal(err)
			}
			if err := raw.Set(ctx, prefix+"layout", "3", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := raw.HSet(ctx, prefix+"job:"+stored.ID, "queue", "wrong").Err(); err != nil {
				t.Fatal(err)
			}
			fresh := redisbackend.New(raw, redisbackend.Options{Prefix: prefix})
			if err := tc.call(fresh, stored); err != nil {
				t.Fatal(err)
			}
			if version := raw.Get(ctx, prefix+"layout").Val(); version != "4" {
				t.Fatalf("transition ran before migration: layout %s", version)
			}
			if tc.name != "delete" {
				if queue := raw.HGet(ctx, prefix+"indexmeta:"+stored.ID, "queue").Val(); queue != "q" {
					t.Fatalf("poisoned provenance: %s", queue)
				}
			}
			for _, state := range kiq.States {
				index := prefix + "qstate:" + string(state) + ":wrong"
				if state == kiq.StatePending {
					index = prefix + "queue:wrong"
				}
				if raw.ZScore(ctx, index, stored.ID).Err() == nil {
					t.Fatalf("job indexed into wrong queue: %s", index)
				}
			}
			// Complete the reported heartbeat -> expiry reproduction as well as
			// cancellation/deferral/retry paths. Raw queue corruption must quarantine,
			// never leave the original queue's active index behind.
			if _, err := fresh.Tick(ctx, backend.Tick{Now: later.Add(time.Hour), Limit: 1}); err != nil {
				t.Fatal(err)
			}
			if raw.ZScore(ctx, prefix+"qstate:active:q", stored.ID).Err() == nil {
				t.Fatal("original active queue index orphaned")
			}
			if tc.name == "heartbeat" && !raw.HExists(ctx, prefix+"quarantine", stored.ID).Val() {
				t.Fatal("corrupt heartbeat job was not quarantined on expiry")
			}
		})
	}
}
