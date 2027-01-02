package server_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestScheduleClients(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			first, second := sharedBackends(t, kind)
			now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			e := server.NewEngine(server.Config{Backend: first, Now: clock})
			clients := []integrationClient{
				localIntegrationClient(t, e, "embedded"),
				remoteIntegrationClient(t, server.NewEngine(server.Config{Backend: second, Now: clock})),
			}
			for i, c := range clients {
				other := clients[1-i]
				req := scheduleRequest()
				req.StartPaused = true
				s, err := c.RegisterSchedule(ctx, req)
				if err != nil || !s.Paused || s.NextRun != nil || s.LastRun != nil {
					t.Fatalf("register: %+v %v", s, err)
				}
				req.StartPaused = false
				req.Job.Args = json.RawMessage(`{"version":2}`)
				if again, err := other.RegisterSchedule(ctx, req); err != nil || !again.Paused {
					t.Fatalf("registration resumed: %+v %v", again, err)
				}
				now = now.Add(time.Hour)
				tickRecurring(t, e, 0)
				s, err = c.RunSchedule(ctx, s.Name)
				if err != nil || !s.Paused || s.LastRun == nil || !s.LastRun.Equal(now) || s.LastJobID == "" || s.NextRun != nil {
					t.Fatalf("run: %+v %v", s, err)
				}
				if got, err := other.Get(ctx, s.LastJobID); err != nil || string(got.Args) != string(req.Job.Args) {
					t.Fatalf("manual job: %+v %v", got, err)
				}
				if _, err := other.RunSchedule(ctx, s.Name); !client.IsCode(err, kiq.CodeScheduleBusy) || client.Temporary(err) {
					t.Fatalf("overlap: %v", err)
				}
				if list, err := other.Schedules(ctx); err != nil || !reflect.DeepEqual(list, []kiq.Schedule{s}) {
					t.Fatalf("list: %+v %v", list, err)
				}
				if _, err := other.Cancel(ctx, s.LastJobID); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					if got, err := c.ResumeSchedule(ctx, s.Name); err != nil || got.Paused || !got.NextRun.Equal(now.Add(time.Second)) {
						t.Fatalf("resume: %+v %v", got, err)
					}
				}
				now = now.Add(500 * time.Millisecond)
				manual, err := other.RunSchedule(ctx, s.Name)
				if err != nil || !manual.NextRun.Equal(now.Add(500*time.Millisecond)) || manual.LastJobID == s.LastJobID {
					t.Fatalf("manual moved phase: %+v %v", manual, err)
				}
				for range 2 {
					if got, err := c.PauseSchedule(ctx, s.Name); err != nil || !got.Paused || got.NextRun != nil || got.LastJobID != manual.LastJobID {
						t.Fatalf("pause: %+v %v", got, err)
					}
				}
				if err := c.RemoveSchedule(ctx, s.Name); err != nil {
					t.Fatal(err)
				}
				if _, err := other.RunSchedule(ctx, s.Name); !client.IsCode(err, kiq.CodeNotFound) {
					t.Fatalf("run removed: %v", err)
				}
				if err := other.RemoveSchedule(ctx, s.Name); !client.IsCode(err, kiq.CodeNotFound) {
					t.Fatalf("remove missing: %v", err)
				}
				if list, err := other.Schedules(ctx); err != nil || len(list) != 0 {
					t.Fatalf("list removed: %+v %v", list, err)
				}
				if job, err := other.Get(ctx, manual.LastJobID); err != nil || job.State != kiq.StatePending {
					t.Fatalf("removed job: %+v %v", job, err)
				}
			}
		})
	}
}

func TestScheduleHTTPArgsLimit(t *testing.T) {
	const args = `"<&>"`
	e := server.NewEngine(server.Config{Backend: memory.New(), ArgsLimit: len(args)})
	c := remoteIntegrationClient(t, e)
	req := scheduleRequest()
	req.Job.Args = json.RawMessage(args)
	if _, err := c.RegisterSchedule(t.Context(), req); err != nil {
		t.Fatalf("register at argument limit: %v", err)
	}
	req.Job.Args = json.RawMessage(`"<&>!"`)
	if _, err := c.RegisterSchedule(t.Context(), req); !client.IsCode(err, kiq.CodeInvalidRequest) {
		t.Fatalf("register over argument limit: %v", err)
	}
	s, err := c.RunSchedule(t.Context(), req.Name)
	if err != nil {
		t.Fatal(err)
	}
	if job, err := e.Get(t.Context(), s.LastJobID); err != nil || string(job.Args) != args {
		t.Fatalf("scheduled job: %+v %v", job, err)
	}
}

func TestScheduleHTTPAuthorizationAndBodies(t *testing.T) {
	e := server.NewEngine(server.Config{Backend: memory.New()})
	body := `{"name":"daily","cron":"0 8 * * *","job":{"queue":"public","type":"mail"}}`
	for _, role := range []string{"admin", "producer", "worker", "metrics"} {
		creds, token := regressionCredentials(t, role, role == "admin")
		h := server.NewHandler(e, creds, nil)
		for _, route := range []struct{ method, path, body string }{
			{"GET", "", ""}, {"POST", "", body}, {"POST", "/daily/run", "{}"}, {"POST", "/daily/pause", "{}"},
			{"POST", "/daily/resume", "{}"}, {"DELETE", "/daily", ""},
		} {
			for auth, want := range map[string]int{"": 401, token: 403} {
				w := request(h, auth, route.method, "/v1/schedules"+route.path, strings.NewReader(route.body))
				if w.Code != want {
					t.Errorf("%s %s: %d %s", role, route.path, w.Code, w.Body)
				}
			}
		}
	}
	creds, token := regressionCredentials(t, "admin", false)
	h := server.NewHandler(e, creds, nil)
	post := func(path, body string, want int) {
		t.Helper()
		w := request(h, token, "POST", "/v1/schedules"+path, strings.NewReader(body))
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
	}
	post("", strings.Replace(body, "queue", "unknown", 1), 400)
	post("", body+"{}", 400)
	post("", body, 200)
	for _, action := range []string{"/run", "/pause", "/resume"} {
		post("/bad%20name"+action, "{}", 400)
		post("/missing"+action, "{}", 404)
		for _, bad := range []string{"", "null", "[]", "{} {}", `{"x":true}`} {
			post("/daily"+action, bad, 400)
		}
	}
	if list, err := e.Schedules(t.Context()); err != nil || len(list) != 1 || list[0].LastRun != nil || list[0].Paused {
		t.Fatalf("invalid requests mutated: %+v %v", list, err)
	}
}
