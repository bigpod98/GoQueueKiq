package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func scheduleRequest() kiq.ScheduleRequest {
	return kiq.ScheduleRequest{
		Name: "check.updates", IntervalSeconds: 1,
		Job: kiq.EnqueueRequest{Queue: "q", Type: "check", Args: json.RawMessage(`{"n":1}`),
			MaxAttempts: 2, MaxDeferrals: 3, TimeoutSeconds: 42, Requires: map[string]string{"pool": "a"}},
	}
}

func tickRecurring(t *testing.T, e *server.Engine, want int) {
	t.Helper()
	if got, err := e.Tick(t.Context()); err != nil || got.Recurring != want {
		t.Fatalf("tick: %+v %v, want %d recurring jobs", got, err, want)
	}
}

// Use separate Redis connections and several engines. Overlap is enabled:
// neither an unfinished job nor a unique key can mask a duplicate enqueue.
func TestScheduleAcrossEngines(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			first, second := sharedBackends(t, kind)
			start := time.Date(2026, 1, 1, 0, 0, 0, 500e6, time.UTC)
			now := start
			engines := make([]*server.Engine, 6)
			for i := range engines {
				engines[i] = server.NewEngine(server.Config{
					Backend: []backend.Backend{first, second}[i%2],
					Now:     func() time.Time { return now.Add(time.Duration(i) * time.Millisecond) },
				})
			}
			req := scheduleRequest()
			req.AllowOverlap = true
			// Establish the phase, then race startup registrations and ticks.
			initial, err := engines[0].RegisterSchedule(ctx, req)
			if err != nil || !initial.NextRun.Equal(start.Add(time.Second)) {
				t.Fatalf("initial: %+v %v", initial, err)
			}
			const rounds = 8
			for i := 1; i <= rounds; i++ {
				now = start.Add(time.Duration(i) * time.Second)
				var wg sync.WaitGroup
				for _, e := range engines {
					wg.Go(func() {
						if _, err := e.RegisterSchedule(ctx, req); err != nil {
							t.Error(err)
						}
						if _, err := e.Tick(ctx); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				s, err := engines[0].Schedules(ctx)
				if err != nil || len(s) != 1 || !s[0].NextRun.Equal(now.Add(time.Second)) {
					t.Fatalf("round %d: %+v %v", i, s, err)
				}
				list, err := engines[0].List(ctx, backend.ListQuery{State: kiq.StatePending})
				if err != nil || len(list.Jobs) != i || list.Jobs[i-1].ID != s[0].LastJobID {
					t.Fatalf("round %d: %d pending %v", i, len(list.Jobs), err)
				}
				// Restart a maintenance engine between occurrences. Its default
				// startup tick must neither enqueue nor reset the interval.
				now = now.Add(500 * time.Millisecond)
				restart := server.NewEngine(server.Config{Backend: second, Now: func() time.Time { return now }})
				again, err := restart.RegisterSchedule(ctx, req)
				if err != nil || !reflect.DeepEqual(again, s[0]) {
					t.Fatalf("restart: %+v %v", again, err)
				}
				tickRecurring(t, restart, 0)
			}
			q, err := first.Queue(ctx, "q", now)
			if err != nil || q.Pending != rounds {
				t.Fatalf("after restart: %+v %v", q, err)
			}
		})
	}
}

func TestScheduleTerminalRuns(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			a, b := sharedBackends(t, kind)
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			e := server.NewEngine(server.Config{Backend: a, Now: func() time.Time { return now }})
			other := server.NewEngine(server.Config{Backend: b, Now: func() time.Time { return now }})
			req := scheduleRequest()
			if _, err := e.RegisterSchedule(ctx, req); err != nil {
				t.Fatal(err)
			}
			fetch := func() backend.LeaseRef {
				t.Helper()
				lease, err := other.Fetch(ctx, "worker", kiq.FetchRequest{Queues: []string{"q"}, Labels: req.Job.Requires})
				if err != nil || lease == nil {
					t.Fatalf("fetch: %v %v", lease, err)
				}
				job := lease.Job
				if job.MaxAttempts != 2 || job.MaxDeferrals != 3 || job.TimeoutSeconds != 42 ||
					!maps.Equal(job.Requires, req.Job.Requires) || string(job.Args) != string(req.Job.Args) || job.UniqueKey != "" {
					t.Fatalf("template lost: %+v", job)
				}
				return backend.LeaseRef{JobID: job.ID, LeaseID: lease.LeaseID, WorkerID: "worker"}
			}
			for _, outcome := range []string{"dead", "cancelled", "deleted", "completed", "cancelRequested", "expired"} {
				now = now.Add(time.Second)
				tickRecurring(t, e, 1)
				now = now.Add(time.Second)
				tickRecurring(t, other, 0) // pending
				ref := fetch()
				if outcome == "cancelRequested" {
					if _, err := e.Cancel(ctx, ref.JobID); err != nil {
						t.Fatal(err)
					}
				}
				now = now.Add(time.Second)
				tickRecurring(t, e, 0) // active, including an outstanding cancellation
				switch outcome {
				case "dead", "cancelRequested":
					state, err := other.Fail(ctx, ref, kiq.FailRequest{Code: "failed"})
					if err != nil || (outcome == "dead" && state != kiq.StateDead) || (outcome == "cancelRequested" && state != kiq.StateCancelled) {
						t.Fatalf("failure: %s %v", state, err)
					}
				case "cancelled", "deleted":
					if _, err := e.Cancel(ctx, ref.JobID); err != nil {
						t.Fatal(err)
					}
					if _, err := other.Defer(ctx, ref, kiq.DeferRequest{Code: "stop"}); err != nil {
						t.Fatal(err)
					}
					if outcome == "deleted" {
						if err := e.Delete(ctx, ref.JobID); err != nil {
							t.Fatal(err)
						}
					}
				case "completed":
					if err := other.Complete(ctx, ref); err != nil {
						t.Fatal(err)
					}
				case "expired":
					if _, err := e.Cancel(ctx, ref.JobID); err != nil {
						t.Fatal(err)
					}
					now = now.Add(time.Minute)
					tickRecurring(t, e, 1) // expiry settles cancellation before occurrence
					if err := other.Complete(ctx, fetch()); err != nil {
						t.Fatal(err)
					}
				}
				// Even a terminal/deleted run must not let a slow engine
				// replay the occurrence, or undo the overlap skip.
				now = now.Add(-time.Millisecond)
				tickRecurring(t, other, 0)
				now = now.Add(time.Millisecond)
				tickRecurring(t, e, 0)
			}
			now = now.Add(time.Second)
			tickRecurring(t, e, 1)
		})
	}
}

func TestScheduleMissedAndUpdates(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start
	e := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time { return now }})
	req := scheduleRequest()
	req.IntervalSeconds = 10
	reg := func() kiq.Schedule {
		t.Helper()
		s, err := e.RegisterSchedule(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	initial := reg()
	now = now.Add(8 * time.Second)
	req.Job.Type = "new"
	req.Job.Args = json.RawMessage(`{"v":2}`)
	if s := reg(); !s.NextRun.Equal(*initial.NextRun) {
		t.Fatalf("phase reset: %+v", s)
	}
	now = start.Add(95 * time.Second)
	tickRecurring(t, e, 1)
	tickRecurring(t, e, 0)
	s := reg()
	if !s.NextRun.Equal(start.Add(100*time.Second)) || !s.LastRun.Equal(now) {
		t.Fatalf("catch up: %+v", s)
	}
	if job, err := e.Get(ctx, s.LastJobID); err != nil || job.Type != "new" || string(job.Args) != string(req.Job.Args) {
		t.Fatalf("updated template: %+v %v", job, err)
	}
	req.AllowOverlap, req.SkipMissed = true, true
	reg()
	now = start.Add(105 * time.Second)
	tickRecurring(t, e, 0) // exactly at the default grace period
	if got := reg(); !got.NextRun.Equal(start.Add(110*time.Second)) || got.LastJobID != s.LastJobID {
		t.Fatalf("skip: %+v", got)
	}
	now = start.Add(110*time.Second + 999*time.Millisecond)
	tickRecurring(t, e, 1)
	latest := reg()
	now = start.Add(time.Second) // slow host deploys a different cadence
	req.IntervalSeconds = 1
	got := reg()
	if got.LastJobID != latest.LastJobID || !got.NextRun.After(*latest.LastRun) {
		t.Fatalf("rewound: %+v", got)
	}
	// Starting an older binary can restore its definition. A re-register
	// with a different period changes the next run but cannot go backwards.
	req.IntervalSeconds = 10
	got = reg()
	if !got.NextRun.Equal(latest.LastRun.Add(10 * time.Second)) {
		t.Fatalf("last registration: %+v", got)
	}
	tickRecurring(t, e, 0)
}

func TestCronOccurrences(t *testing.T) {
	for _, tc := range []struct{ expr, zone, at, want string }{
		{"*/15 8-17 * * 1-5", "", "2026-01-02T17:45:00Z", "2026-01-05T08:00:00Z"},
		{"1,15-55/20 * * * 7", "UTC", "2026-01-04T00:15:12Z", "2026-01-04T00:35:00Z"},
		{"30 2 * * *", "America/New_York", "2026-03-08T05:00:00Z", "2026-03-09T06:30:00Z"},
		{"30 1 * * *", "America/New_York", "2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z"},
		// Chicago's old offset included seconds. The switch to standard
		// time repeated noon before the next old-style minute boundary.
		{"0 12 * * *", "America/Chicago", "1883-11-18T17:59:58Z", "1883-11-18T18:00:00Z"},
		{"0 8 * * *", "Asia/Kathmandu", "2026-01-01T00:00:00Z", "2026-01-01T02:15:00Z"},
		{"0 0 29 2 *", "UTC", "2096-02-29T00:00:00Z", "2104-02-29T00:00:00Z"},
		{"0 0 31 * 0", "UTC", "2026-01-01T00:00:00Z", "2026-01-04T00:00:00Z"},
	} {
		now, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		e := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time { return now }})
		req := scheduleRequest()
		req.IntervalSeconds, req.Cron, req.TimeZone = 0, tc.expr, tc.zone
		s, err := e.RegisterSchedule(t.Context(), req)
		if err != nil || s.NextRun == nil || s.NextRun.Format(time.RFC3339) != tc.want {
			t.Fatalf("%+v: next %v %v", tc, s.NextRun, err)
		}
		now = *s.NextRun
		tickRecurring(t, e, 1)
		tickRecurring(t, e, 0)
	}
}

func TestScheduleOmittedArgsWithSmallLimit(t *testing.T) {
	now := time.Now().UTC()
	e := server.NewEngine(server.Config{Backend: memory.New(), ArgsLimit: 1, Now: func() time.Time { return now }})
	req := scheduleRequest()
	req.Job.Args = nil
	for _, c := range []integrationClient{remoteIntegrationClient(t, e), localIntegrationClient(t, e, "embedded")} {
		if _, err := c.RegisterSchedule(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(time.Second)
	tickRecurring(t, e, 1)
	list, err := e.List(t.Context(), backend.ListQuery{State: kiq.StatePending})
	if err != nil || len(list.Jobs) != 1 || string(list.Jobs[0].Args) != "null" {
		t.Fatalf("default args: %+v %v", list, err)
	}
}

func TestScheduleValidation(t *testing.T) {
	e := server.NewEngine(server.Config{Backend: memory.New()})
	for _, expr := range []string{"", "@daily", "1 2 3 4", "* * * * * *", "60 * * * *", "* 24 * * *", "1, * * * *", "0 3 31 2 *", "0 2 * 13 0", "0 * * * 8", "*/0 * * * *", "1/2 * * * *", "0 4-2 * * *", "+1 * * * *", "0 * * * 1-", strings.Repeat("1,", 260) + "2 * * * *"} {
		req := scheduleRequest()
		req.IntervalSeconds, req.Cron = 0, expr
		if _, err := e.RegisterSchedule(t.Context(), req); !errors.As(err, new(*server.InvalidError)) {
			t.Errorf("%q accepted: %v", expr, err)
		}
	}
	for _, edit := range []func(*kiq.ScheduleRequest){
		func(r *kiq.ScheduleRequest) { r.Name = "bad name" },
		func(r *kiq.ScheduleRequest) { r.Cron = "* * * * *" },
		func(r *kiq.ScheduleRequest) { r.TimeZone = "UTC" },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds = -1 },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds, r.Cron, r.TimeZone = 0, "* * * * *", "Local" },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds, r.Cron, r.TimeZone = 0, "* * * * *", "localtime" },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds, r.Cron, r.TimeZone = 0, "* * * * *", "./localtime" },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds, r.Cron, r.TimeZone = 0, "* * * * *", "posixrules" },
		func(r *kiq.ScheduleRequest) { r.IntervalSeconds, r.Cron, r.TimeZone = 0, "* * * * *", "bad/zone" },
		func(r *kiq.ScheduleRequest) { r.Job.UniqueKey = "unique" },
		func(r *kiq.ScheduleRequest) { r.Job.RunAt = new(time.Time) },
		func(r *kiq.ScheduleRequest) { r.Job.Args = json.RawMessage("bad") },
		func(r *kiq.ScheduleRequest) { r.Job.MaxAttempts = -1 },
		func(r *kiq.ScheduleRequest) { r.Job.Queue = "" },
	} {
		req := scheduleRequest()
		edit(&req)
		if _, err := e.RegisterSchedule(t.Context(), req); !errors.As(err, new(*server.InvalidError)) {
			t.Errorf("%+v accepted: %v", req, err)
		}
	}
	if got, err := e.Schedules(t.Context()); err != nil || len(got) != 0 {
		t.Fatalf("invalid registrations persisted: %+v %v", got, err)
	}
}

// A tick that already read the old version must not resurrect a removed
// schedule, overwrite a pause or enqueue the old template.
type blockedScheduleStore struct {
	backend.Backend
	ready, release chan struct{}
}

func (b blockedScheduleStore) ChangeSchedule(ctx context.Context, change backend.ScheduleChange) (bool, error) {
	close(b.ready)
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-b.release:
		return b.Backend.ChangeSchedule(ctx, change)
	}
}

func TestScheduleOperatorWinsRace(t *testing.T) {
	for _, op := range []string{"pause", "remove", "replace"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			store := blockedScheduleStore{memory.New(), make(chan struct{}), make(chan struct{})}
			a := server.NewEngine(server.Config{Backend: store.Backend, Now: clock})
			b := server.NewEngine(server.Config{Backend: store, Now: clock})
			req := scheduleRequest()
			if _, err := a.RegisterSchedule(ctx, req); err != nil {
				t.Fatal(err)
			}
			now = now.Add(time.Second)
			done := make(chan error, 1)
			go func() { _, err := b.Tick(ctx); done <- err }()
			select {
			case <-store.ready:
			case err := <-done:
				t.Fatalf("no occurrence proposed: %v", err)
			}
			var err error
			switch op {
			case "pause":
				_, err = a.PauseSchedule(ctx, req.Name)
			case "remove":
				err = a.RemoveSchedule(ctx, req.Name)
			case "replace":
				req.Job.Type = "new"
				_, err = a.RegisterSchedule(ctx, req)
			}
			close(store.release)
			if err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if q, err := a.Queue(ctx, "q"); err != nil || q.Pending != 0 {
				t.Fatalf("stale occurrence: %+v %v", q, err)
			}
			if op == "replace" {
				tickRecurring(t, a, 1)
				list, err := a.List(ctx, backend.ListQuery{State: kiq.StatePending})
				if err != nil || len(list.Jobs) != 1 || list.Jobs[0].Type != "new" {
					t.Fatalf("replacement: %+v %v", list, err)
				}
			} else {
				tickRecurring(t, a, 0)
			}
		})
	}
}

func TestSkipMissedGrace(t *testing.T) {
	due := time.Date(2026, 1, 2, 8, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name       string
		tick, late time.Duration
		want       int
	}{
		{"jitter", time.Second, time.Second + time.Millisecond, 1},
		{"below floor", time.Second, 5*time.Second - time.Millisecond, 1},
		{"at floor", time.Second, 5 * time.Second, 0},
		{"below three ticks", 3 * time.Second, 9*time.Second - time.Millisecond, 1},
		{"at three ticks", 3 * time.Second, 9 * time.Second, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			now := due.Add(-time.Hour)
			e := server.NewEngine(server.Config{Backend: memory.New(), TickInterval: test.tick, Now: func() time.Time { return now }})
			req := scheduleRequest()
			req.Cron, req.IntervalSeconds, req.SkipMissed = "0 8 * * *", 0, true
			if _, err := e.RegisterSchedule(t.Context(), req); err != nil {
				t.Fatal(err)
			}
			now = due.Add(-time.Millisecond)
			tickRecurring(t, e, 0)
			now = due.Add(test.late)
			tickRecurring(t, e, test.want)
			list, err := e.Schedules(t.Context())
			if err != nil || len(list) != 1 || !list[0].NextRun.Equal(due.AddDate(0, 0, 1)) {
				t.Fatalf("next run: %+v %v", list, err)
			}
		})
	}
}

func TestScheduleTickErrorNamesSchedule(t *testing.T) {
	now := time.Now().UTC()
	cfg := server.Config{Backend: memory.New(), Now: func() time.Time { return now }}
	req := scheduleRequest()
	req.Job.Args = json.RawMessage(`"private"`)
	if _, err := server.NewEngine(cfg).RegisterSchedule(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	cfg.ArgsLimit = 1
	now = now.Add(time.Second)
	if _, err := server.NewEngine(cfg).Tick(t.Context()); err == nil || !strings.Contains(err.Error(), req.Name) || strings.Contains(err.Error(), "private") {
		t.Fatalf("want schedule name without payload, got %v", err)
	}
}

// A tick just before the first occurrence and one just after the second
// must not inadvertently coalesce a pair of one-second runs.
func TestRunOneSecondSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		e := server.NewEngine(server.Config{Backend: memory.New(), Now: func() time.Time {
			now := time.Now()
			if now.Sub(start) >= 2*time.Second {
				return now.Add(2 * time.Millisecond)
			}
			return now
		}})
		go e.Run(ctx)
		synctest.Wait()
		time.Sleep(time.Millisecond)
		req := scheduleRequest()
		req.SkipMissed, req.AllowOverlap = true, true
		if _, err := e.RegisterSchedule(ctx, req); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		q, err := e.Queue(ctx, req.Job.Queue)
		if err != nil || q.Pending != 2 {
			t.Fatalf("want two runs, got %+v %v", q, err)
		}
	})
}
