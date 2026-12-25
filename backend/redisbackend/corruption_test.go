package redisbackend_test

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestCorruptClaimsQuarantined(t *testing.T) {
	for _, field := range []string{"requires", "attempt", "maxAttempts", "queue", "runAt", "lastError", "progress"} {
		t.Run(field, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := context.Background()
			// More corrupt jobs than a single claim's 200-entry inspection budget.
			var damaged []kiq.Job
			for i := range 205 {
				job := newJob("q", "", t0.Add(-time.Second))
				job.ID = fmt.Sprintf("bad-%03d", i)
				job.Requires = map[string]string{"distinct": fmt.Sprint(i)}
				damaged = append(damaged, enqueue(t, b, job))
			}
			healthy := enqueue(t, b, newJob("q", "", t0))
			for _, job := range damaged {
				if field == "attempt" {
					if err := raw.HDel(ctx, prefix+"job:"+job.ID, field).Err(); err != nil {
						t.Fatal(err)
					}
				} else if field == "progress" {
					if err := raw.HSet(ctx, prefix+"job:"+job.ID, field, `{"fraction":"invalid"}`).Err(); err != nil {
						t.Fatal(err)
					}
				} else if err := raw.HSet(ctx, prefix+"job:"+job.ID, field, "invalid").Err(); err != nil {
					t.Fatal(err)
				}
			}
			got := claim(t, b, "q", t0)
			if got.ID != healthy.ID {
				t.Fatalf("claimed %s, want %s", got.ID, healthy.ID)
			}
			if n := raw.HLen(ctx, prefix+"quarantine").Val(); n != int64(len(damaged)) {
				t.Fatalf("quarantine count %d", n)
			}
			stats, err := b.Stats(ctx)
			if err != nil || stats.Quarantined != int64(len(damaged)) || stats.States[kiq.StatePending] != 0 ||
				stats.States[kiq.StateActive] != 1 || stats.Processed != 0 || stats.Failed != 0 {
				t.Fatalf("stats after claim: %+v %v", stats, err)
			}
			if n := raw.ZCard(ctx, prefix+"state:pending").Val(); n != 0 {
				t.Fatalf("pending count %d", n)
			}
			if n := raw.ZCard(ctx, prefix+"queue:q").Val(); n != 0 {
				t.Fatalf("queue count %d", n)
			}
			if n := raw.ZCard(ctx, prefix+"heads:q").Val(); n != 0 {
				t.Fatalf("heads count %d", n)
			}
			for _, job := range damaged {
				if state := raw.HGet(ctx, prefix+"job:"+job.ID, "state").Val(); state != "pending" {
					t.Fatalf("partial transition: %s", state)
				}
			}
		})
	}
}

func TestCorruptExpiryQuarantined(t *testing.T) {
	for _, field := range []string{"attempt", "maxAttempts", "requires", "progress"} {
		t.Run(field, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := context.Background()
			var damaged []kiq.Job
			for range 3 {
				enqueue(t, b, newJob("q", "", t0))
				damaged = append(damaged, claim(t, b, "q", t0))
			}
			enqueue(t, b, newJob("q", "", t0))
			healthy := claim(t, b, "q", t0)
			for _, job := range damaged {
				if field == "attempt" {
					if err := raw.HDel(ctx, prefix+"job:"+job.ID, field).Err(); err != nil {
						t.Fatal(err)
					}
				} else if field == "progress" {
					if err := raw.HSet(ctx, prefix+"job:"+job.ID, field, `{"fraction":"invalid"}`).Err(); err != nil {
						t.Fatal(err)
					}
				} else if err := raw.HSet(ctx, prefix+"job:"+job.ID, field, "invalid").Err(); err != nil {
					t.Fatal(err)
				}
			}
			expired := 0
			for range 4 {
				result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute), Limit: 1})
				if err != nil || result.Expired > 1 {
					t.Fatalf("bounded expiry: %+v %v", result, err)
				}
				expired += result.Expired
			}
			if expired != 1 {
				t.Fatalf("healthy expiries %d", expired)
			}
			got, err := b.Get(ctx, healthy.ID)
			if err != nil || got.State != kiq.StatePending {
				t.Fatalf("healthy job: %+v %v", got, err)
			}
			if n := raw.HLen(ctx, prefix+"quarantine").Val(); n != 3 {
				t.Fatalf("quarantine count %d", n)
			}
			if n := raw.ZCard(ctx, prefix+"state:active").Val(); n != 0 {
				t.Fatalf("active count %d", n)
			}
			if n := raw.ZCard(ctx, prefix+"qstate:active:q").Val(); n != 0 {
				t.Fatalf("queue active count %d", n)
			}
			stats, err := b.Stats(ctx)
			if err != nil || stats.Processed != 1 || stats.Failed != 1 || stats.Quarantined != 3 || stats.States[kiq.StateActive] != 0 {
				t.Fatalf("counters: %+v %v", stats, err)
			}
			for _, job := range damaged {
				if raw.HExists(ctx, prefix+"job:"+job.ID, "lastError").Val() && raw.HGet(ctx, prefix+"job:"+job.ID, "lastError").Val() != "" {
					t.Fatal("partial expiry error mutation")
				}
			}
		})
	}
}

func TestQuarantineSurvivesJobActionsAndRetention(t *testing.T) {
	for _, state := range []string{"pending", "cancelled"} {
		t.Run(state, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := t.Context()
			job := enqueue(t, b, newJob("q", "unique", t0))
			jk := prefix + "job:" + job.ID
			if err := raw.HDel(ctx, jk, "maxAttempts").Err(); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := b.Claim(ctx, backend.Claim{Queues: []string{"q"}, LeaseID: "l", WorkerID: "w", Now: t0, Deadline: t0.Add(time.Minute)}); err != nil || ok {
				t.Fatalf("claim damaged job: %v %v", ok, err)
			}
			reason, err := raw.HGet(ctx, prefix+"quarantine", job.ID).Result()
			if err != nil || reason == "" {
				t.Fatalf("quarantine reason: %q %v", reason, err)
			}
			later := t0.Add(time.Hour)
			if state == "cancelled" {
				// Earlier versions could cancel a quarantined job and leave
				// it in the ordinary retention indexes.
				if err := raw.HSet(ctx, jk, "state", state).Err(); err != nil {
					t.Fatal(err)
				}
				for _, key := range []string{"state:cancelled", "qstate:cancelled:q"} {
					if err := raw.ZAdd(ctx, prefix+key, redis.Z{Score: float64(t0.UnixMilli()), Member: job.ID}).Err(); err != nil {
						t.Fatal(err)
					}
				}
				// A stale state index must not hide an existing quarantine marker.
				if stats, err := b.Stats(ctx); err != nil || stats.Quarantined != 1 {
					t.Fatalf("stats before retention: %+v %v", stats, err)
				}
			}
			before, err := raw.HGetAll(ctx, jk).Result()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.Cancel(ctx, job.ID, t0); err == nil || !strings.Contains(err.Error(), "quarantined") {
				t.Fatalf("cancel: %v", err)
			}
			if _, err := b.Retry(ctx, job.ID, t0); err == nil || !strings.Contains(err.Error(), "quarantined") {
				t.Fatalf("retry: %v", err)
			}
			result, err := b.Tick(ctx, backend.Tick{Now: later, CompletedBefore: later, DeadBefore: later})
			if err != nil || result.Pruned != 0 {
				t.Fatalf("pruned evidence: %+v %v", result, err)
			}
			after, err := raw.HGetAll(ctx, jk).Result()
			if err != nil || !maps.Equal(before, after) || raw.HGet(ctx, prefix+"quarantine", job.ID).Val() != reason {
				t.Fatalf("quarantine evidence changed: %v %v", after, err)
			}
			if stats, err := b.Stats(ctx); err != nil || stats.Quarantined != 1 || stats.States[kiq.State(state)] != 0 {
				t.Fatalf("stats after retention: %+v %v", stats, err)
			}
			for _, key := range []string{"queue:q", "state:pending", "state:cancelled", "qstate:cancelled:q", "unique:unique"} {
				if n, err := raw.Exists(ctx, prefix+key).Result(); err != nil || n != 0 {
					t.Fatalf("quarantined job left %s: %d %v", key, n, err)
				}
			}
			if state == "cancelled" {
				if err := b.Delete(ctx, job.ID); err != nil {
					t.Fatal(err)
				}
				if raw.Exists(ctx, jk).Val() != 0 || raw.HExists(ctx, prefix+"quarantine", job.ID).Val() {
					t.Fatal("explicit deletion left raw evidence or quarantine marker")
				}
				if stats, err := b.Stats(ctx); err != nil || stats.Quarantined != 0 {
					t.Fatalf("stats after deletion: %+v %v", stats, err)
				}
			}
		})
	}
}

func TestQuarantinedLeaseCannotMutateJob(t *testing.T) {
	b, raw, prefix := open(t)
	defer b.Close()
	ctx := t.Context()
	enqueue(t, b, newJob("q", "", t0))
	job := claim(t, b, "q", t0)
	jk := prefix + "job:" + job.ID
	if err := raw.HDel(ctx, jk, "maxAttempts").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Tick(ctx, backend.Tick{Now: *job.LeaseDeadline}); err != nil {
		t.Fatal(err)
	}
	before, err := raw.HGetAll(ctx, jk).Result()
	if err != nil {
		t.Fatal(err)
	}
	// A report timestamped before the maintenance tick can arrive after quarantine.
	lease := ref(job)
	_, hb := b.Heartbeat(ctx, lease, t0, t0.Add(time.Hour), nil)
	complete := b.Complete(ctx, lease, t0)
	_, fail := b.Fail(ctx, lease, backend.Failure{Now: t0})
	_, deferErr := b.Defer(ctx, lease, backend.Deferral{Now: t0})
	for _, err := range []error{hb, complete, fail, deferErr} {
		if err == nil || !strings.Contains(err.Error(), "quarantined") {
			t.Fatalf("lease mutation: %v", err)
		}
	}
	after, err := raw.HGetAll(ctx, jk).Result()
	if err != nil || !maps.Equal(before, after) {
		t.Fatalf("quarantined lease modified: %v %v", after, err)
	}
}

type beforeReportBackend struct {
	backend.Backend
	beforeReport func()
}

func (b beforeReportBackend) Fail(ctx context.Context, lease backend.LeaseRef, failure backend.Failure) (kiq.State, error) {
	b.beforeReport()
	return b.Backend.Fail(ctx, lease, failure)
}

func (b beforeReportBackend) Defer(ctx context.Context, lease backend.LeaseRef, deferral backend.Deferral) (kiq.State, error) {
	b.beforeReport()
	return b.Backend.Defer(ctx, lease, deferral)
}

func TestFailValidatesStoredAttemptBeforeWrites(t *testing.T) {
	for _, tc := range []struct{ field, value string }{
		{"maxAttempts", "missing"}, {"attempt", "missing"}, {"attempt", ""}, {"maxAttempts", "bad"}, {"attempt", "0"},
		{"maxAttempts", "0"}, {"attempt", "1.5"}, {"maxAttempts", "9007199254740992"},
	} {
		testRejectedReport(t, "fail", tc.field, tc.value)
	}
}

func TestDeferValidatesStoredBudgetBeforeWrites(t *testing.T) {
	for _, tc := range []struct{ field, value string }{
		{"attempt", "missing"}, {"attempt", ""}, {"attempt", "0"}, {"attempt", "1.5"},
		{"deferrals", "missing"}, {"deferrals", ""}, {"deferrals", "-0"}, {"deferrals", "-1"}, {"deferrals", "9007199254740991"},
		{"maxDeferrals", "missing"}, {"maxDeferrals", ""}, {"maxDeferrals", "bad"}, {"maxDeferrals", "-1"}, {"maxDeferrals", "-0"},
	} {
		testRejectedReport(t, "defer", tc.field, tc.value)
	}
}

func testRejectedReport(t *testing.T, op, field, value string) {
	t.Helper()
	t.Run(field+"="+value, func(t *testing.T) {
		b, raw, prefix := open(t)
		defer b.Close()
		ctx := t.Context()
		enqueue(t, b, newJob("q", "held", t0))
		job := claim(t, b, "q", t0)
		jk := prefix + "job:" + job.ID
		before, err := raw.HGetAll(ctx, jk).Result()
		if err != nil {
			t.Fatal(err)
		}
		original := before[field]
		// Damage the job between the engine read and the first report.
		damage := func() {
			if value == "missing" {
				delete(before, field)
				err = raw.HDel(ctx, jk, field).Err()
			} else {
				before[field] = value
				err = raw.HSet(ctx, jk, field, value).Err()
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		engine := server.NewEngine(server.Config{
			Backend: beforeReportBackend{Backend: b, beforeReport: damage},
			Now:     func() time.Time { return t0 },
		})
		defer engine.StopFetching()
		lease := ref(job)
		var first error
		var report func() (kiq.State, error)
		var want kiq.State
		later := t0.Add(time.Minute)
		switch op {
		case "defer":
			d := backend.Deferral{Now: t0, RunAt: later, Reason: kiq.Deferral{Code: "busy", At: t0}}
			_, first = engine.Defer(ctx, lease, kiq.DeferRequest{Code: "busy", DeferInSeconds: 60})
			report = func() (kiq.State, error) { return b.Defer(ctx, lease, d) }
			want = kiq.StateDeferred
		case "fail":
			f := backend.Failure{Now: t0, RetryAt: &later, Error: kiq.JobError{Code: "failed", Attempt: job.Attempt, At: t0}}
			_, first = engine.Fail(ctx, lease, kiq.FailRequest{Code: "failed", Retryable: true})
			report = func() (kiq.State, error) { return b.Fail(ctx, lease, f) }
			want = kiq.StateRetrying
		default:
			t.Fatal(op)
		}
		_, again := report()
		for _, err := range []error{first, again} {
			if err == nil || !strings.Contains(err.Error(), "invalid_attempt_budget") {
				t.Errorf("%s report: %v", op, err)
			}
		}
		if after, err := raw.HGetAll(ctx, jk).Result(); err != nil || !maps.Equal(before, after) {
			t.Errorf("rejected reports changed the job: %v", err)
		}
		if stats, err := b.Stats(ctx); err != nil || stats.Processed != 0 || stats.Failed != 0 || stats.Deferred != 0 {
			t.Errorf("rejected reports changed counters: %+v %v", stats, err)
		}
		for _, key := range []string{"state:active", "qstate:active:q"} {
			if at, err := raw.ZScore(ctx, prefix+key, job.ID).Result(); err != nil || at != float64(job.LeaseDeadline.UnixMilli()) {
				t.Fatalf("rejected reports changed %s: %v %v", key, at, err)
			}
		}
		if err := raw.HSet(ctx, jk, field, original).Err(); err != nil {
			t.Fatal(err)
		}
		if state, err := report(); err != nil || state != want {
			t.Fatalf("valid report: %s %v", state, err)
		}
		// Replaying a settled report only needs its stored outcome.
		if err := raw.HDel(ctx, jk, field).Err(); err != nil {
			t.Fatal(err)
		}
		if state, err := report(); err != nil || state != want {
			t.Fatalf("replayed report: %s %v", state, err)
		}
		stats, err := b.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if op == "defer" {
			if stats.Deferred != 1 || stats.Processed != 0 || stats.Failed != 0 {
				t.Fatalf("replayed deferral counters: %+v", stats)
			}
		} else if stats.Processed != 1 || stats.Failed != 1 || stats.Deferred != 0 {
			t.Fatalf("replayed failure counters: %+v", stats)
		}
	})
}

// These damaged integers all decode as zero on the engine's initial read.
// A rejected report must leave the lease visible to expiry, which must
// quarantine the job instead of issuing a second attempt or holding its key.
func TestRejectedDeferralPreservesLeaseExpiry(t *testing.T) {
	for _, tc := range []struct{ field, value string }{
		{"attempt", ""}, {"attempt", "0"}, {"attempt", "-0"},
		{"deferrals", "-0"}, {"maxDeferrals", "-0"},
	} {
		t.Run(tc.field+"="+tc.value, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := t.Context()
			j := newJob("q", "held", t0)
			j.MaxAttempts = 1
			enqueue(t, b, j)
			job := claim(t, b, "q", t0)
			if err := raw.HSet(ctx, prefix+"job:"+job.ID, tc.field, tc.value).Err(); err != nil {
				t.Fatal(err)
			}
			engine := server.NewEngine(server.Config{Backend: b, Now: func() time.Time { return t0 }})
			defer engine.StopFetching()
			for range 5 {
				if _, err := engine.Defer(ctx, ref(job), kiq.DeferRequest{Code: "busy"}); err == nil {
					t.Fatal("accepted a deferral with a damaged counter")
				}
			}
			if held, err := b.GetByUniqueKey(ctx, "held"); err != nil || held.ID != job.ID {
				t.Fatalf("unique key before expiry: %q %v", held.ID, err)
			}
			if result, err := b.Tick(ctx, backend.Tick{Now: t0.Add(time.Minute)}); err != nil || result.Expired != 0 {
				t.Fatalf("expiry counted a damaged job: %+v %v", result, err)
			}
			if !raw.HExists(ctx, prefix+"quarantine", job.ID).Val() {
				t.Fatal("expiry could not find the damaged job")
			}
			if _, created, err := b.Enqueue(ctx, newJob("q", "held", t0)); err != nil || !created {
				t.Fatalf("unique key still held after quarantine: %v %v", created, err)
			}
		})
	}
}

func TestClaimRejectsDamagedAttemptCounter(t *testing.T) {
	for _, value := range []string{"-0", "1", "9007199254740991"} {
		t.Run(value, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := t.Context()
			j := newJob("q", "held", t0.Add(-time.Minute))
			j.MaxAttempts = 1
			enqueue(t, b, j)
			healthy := enqueue(t, b, newJob("q", "", t0))
			if err := raw.HSet(ctx, prefix+"job:"+j.ID, "attempt", value).Err(); err != nil {
				t.Fatal(err)
			}
			got := claim(t, b, "q", t0)
			if got.ID != healthy.ID || got.Attempt != 1 {
				t.Fatalf("claimed %s on attempt %d, want %s on attempt 1", got.ID, got.Attempt, healthy.ID)
			}
			if !raw.HExists(ctx, prefix+"quarantine", j.ID).Val() || raw.Exists(ctx, prefix+"unique:held").Val() != 0 {
				t.Fatal("damaged job was not quarantined with its key released")
			}
		})
	}
}
