package redisbackend_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// TestQuarantineCountPaths checks that claim, promotion and lease expiry
// each quarantine a damaged job once, preserve its record and leave the
// count visible to a new backend instance.
func TestQuarantineCountPaths(t *testing.T) {
	later := t0.Add(time.Minute)
	tick := func(t *testing.T, b backend.Backend) {
		t.Helper()
		if _, err := b.Tick(t.Context(), backend.Tick{Now: later}); err != nil {
			t.Fatal(err)
		}
	}
	paths := []struct {
		name  string
		state kiq.State
		run   func(*testing.T, backend.Backend)
	}{
		{"claim", kiq.StatePending, func(t *testing.T, b backend.Backend) {
			t.Helper()
			if job, ok, err := b.Claim(t.Context(), backend.Claim{Queues: []string{"q"}, WorkerID: "w", LeaseID: kiq.NewToken(), Now: t0, Deadline: later}); err != nil || ok {
				t.Fatalf("claim of a damaged job: %s %v %v", job.ID, ok, err)
			}
		}},
		{"promote scheduled", kiq.StateScheduled, tick},
		{"promote retrying", kiq.StateRetrying, tick},
		{"promote deferred", kiq.StateDeferred, tick},
		{"expire", kiq.StateActive, tick},
	}
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			b, raw, prefix := open(t)
			defer b.Close()
			ctx := t.Context()
			job := newJob("q", "", t0)
			if path.state != kiq.StateActive {
				job.State = path.state
			}
			enqueue(t, b, job)
			if path.state == kiq.StateActive {
				claim(t, b, "q", t0)
			}
			jk := prefix + "job:" + job.ID
			if err := raw.HSet(ctx, jk, "maxAttempts", "damaged").Err(); err != nil {
				t.Fatal(err)
			}
			evidence := raw.HGetAll(ctx, jk).Val()
			want := func(b backend.Backend, inState, quarantined int64) {
				t.Helper()
				stats, err := b.Stats(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var total int64
				for _, count := range stats.States {
					total += count
				}
				if total != inState || stats.States[path.state] != inState || stats.Quarantined != quarantined ||
					stats.Processed != 0 || stats.Failed != 0 || stats.Deferred != 0 {
					t.Fatalf("Stats: %+v, want %d %s and %d quarantined", stats, inState, path.state, quarantined)
				}
			}
			// Damage counts only once a claim or tick has found it.
			want(b, 1, 0)
			for range 2 {
				path.run(t, b)
				want(b, 0, 1)
			}
			want(redisbackend.New(raw, redisbackend.Options{Prefix: prefix}), 0, 1)
			if after := raw.HGetAll(ctx, jk).Val(); !maps.Equal(evidence, after) {
				t.Fatalf("evidence changed: %v, want %v", after, evidence)
			}
		})
	}
}

// TestQuarantineOverHTTP checks what kiqd shows of quarantined records: the
// count for unrestricted observers, the stale record by ID only, and neither
// lease credentials nor stored data in summaries, errors, or lease logs.
func TestQuarantineOverHTTP(t *testing.T) {
	b, raw, prefix := open(t)
	defer b.Close()
	ctx := t.Context()
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	now := t0
	engine := server.NewEngine(server.Config{Backend: b, Log: log, Now: func() time.Time { return now }})
	defer engine.StopFetching()
	tokens, entries := map[string]string{}, []string{}
	for _, credential := range []struct{ id, role, queues string }{
		{"admin", "admin", ``}, {"metrics", "metrics", ``}, {"producer", "producer", ``}, {"worker", "worker", ``},
		{"scoped-admin", "admin", `"q"`}, {"scoped-metrics", "metrics", `"q"`}, {"other", "admin", `"wrong"`},
	} {
		tokens[credential.id] = kiq.NewToken()
		entries = append(entries, fmt.Sprintf(`{"id":%q,"roles":[%q],"queues":[%s],"tokenSha256":%q}`,
			credential.id, credential.role, credential.queues, server.HashToken(tokens[credential.id])))
	}
	credentials, err := server.ParseCredentials([]byte(`{"credentials":[` + strings.Join(entries, ",") + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	handler := server.NewHandler(engine, credentials, log)
	call := func(credential, method, path, body string, status int) string {
		t.Helper()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+tokens[credential])
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != status {
			t.Fatalf("%s %s as %s: %d %s, want %d", method, path, credential, response.Code, response.Body, status)
		}
		return response.Body.String()
	}
	damage := func(id, field, value string) {
		t.Helper()
		if err := raw.HSet(ctx, prefix+"job:"+id, field, value).Err(); err != nil {
			t.Fatal(err)
		}
	}

	// One job is quarantined by maintenance and two by a claim. Each damaged
	// field makes GET behave differently.
	held := func(key string) kiq.Job {
		job := newJob("q", key, t0)
		job.Args = json.RawMessage(`{"payload":"private-args"}`)
		return enqueue(t, b, job)
	}
	expired := held("expired-key")
	var lease kiq.Lease
	if err := json.Unmarshal([]byte(call("worker", http.MethodPost, "/v1/fetch", `{"queues":["q"],"leaseSeconds":60}`, 200)), &lease); err != nil || lease.Job.ID != expired.ID {
		t.Fatalf("fetch: %+v %v", lease.Job, err)
	}
	undecodable, moved := held("undecodable-key"), held("moved-key")
	damage(expired.ID, "maxAttempts", "0")
	damage(undecodable.ID, "maxAttempts", "private-malformed-value")
	damage(moved.ID, "queue", "wrong")
	call("worker", http.MethodPost, "/v1/fetch", `{"queues":["q"]}`, 204)
	now = t0.Add(time.Minute)
	if result, err := engine.Tick(ctx); err != nil || result.Expired != 0 {
		t.Fatalf("Tick: %+v %v", result, err)
	}

	private := []string{lease.LeaseID, "private-args", "private-malformed-value", "-key", expired.ID, undecodable.ID, moved.ID}
	redacted := func(what, text string) {
		t.Helper()
		for _, secret := range private {
			if strings.Contains(text, secret) {
				t.Fatalf("%s discloses %q: %s", what, secret, text)
			}
		}
	}
	for _, observer := range []struct{ path, want, allowed string }{
		{"/v1/stats", `"quarantined":3`, "admin"},
		{"/metrics", "\nkiq_quarantined_jobs 3\n", "admin metrics"},
	} {
		for id := range tokens {
			if !strings.Contains(" "+observer.allowed+" ", " "+id+" ") {
				if body := call(id, http.MethodGet, observer.path, "", 403); strings.Contains(body, "quarantine") {
					t.Fatalf("%s told %s about quarantine: %s", observer.path, id, body)
				}
				continue
			}
			body := call(id, http.MethodGet, observer.path, "", 200)
			if !strings.Contains(body, observer.want) {
				t.Fatalf("%s lacks %q: %s", observer.path, observer.want, body)
			}
			redacted(observer.path, body)
		}
	}

	// Lists and key lookups leave the records out.
	for _, state := range kiq.States {
		if body := call("admin", http.MethodGet, "/v1/jobs?state="+string(state), "", 200); body != "{\"jobs\":[]}\n" {
			t.Fatalf("%s list: %s", state, body)
		}
	}
	for _, key := range []string{"expired-key", "undecodable-key", "moved-key"} {
		call("admin", http.MethodGet, "/v1/jobs/by-unique-key?key="+key, "", 404)
	}

	// GET returns the record as stored, with its old state, if it decodes.
	var got kiq.Job
	body := call("producer", http.MethodGet, "/v1/jobs/"+expired.ID, "", 200)
	if err := json.Unmarshal([]byte(body), &got); err != nil || got.State != kiq.StateActive || got.MaxAttempts != 0 {
		t.Fatalf("quarantined job: %+v %v", got, err)
	}
	if strings.Contains(body, lease.LeaseID) {
		t.Fatalf("GET discloses the lease: %s", body)
	}
	redacted("GET error", call("admin", http.MethodGet, "/v1/jobs/"+undecodable.ID, "", 503))
	redacted("GET log", logs.String())
	if !strings.Contains(logs.String(), "maxAttempts") {
		t.Fatal("GET log did not identify the malformed field")
	}
	// Queue scope follows the stored queue field, damaged or not.
	call("scoped-admin", http.MethodGet, "/v1/jobs/"+moved.ID, "", 404)
	call("other", http.MethodGet, "/v1/jobs/"+moved.ID, "", 200)

	// Rejected actions explain themselves in the log, not the response.
	logs.Reset()
	redacted("cancel", call("admin", http.MethodPost, "/v1/jobs/"+expired.ID+"/cancel", `{}`, 503))
	redacted("retry", call("admin", http.MethodPost, "/v1/jobs/"+expired.ID+"/retry", `{}`, 503))
	call("admin", http.MethodDelete, "/v1/jobs/"+expired.ID, "", 409)
	// A replica with a slower clock can still see this lease as live.
	now = t0
	for action, report := range map[string]string{
		"heartbeat": `{"leaseSeconds":60}`, "complete": `{}`, "fail": `{"code":"failed"}`, "defer": `{"code":"busy"}`,
	} {
		redacted(action, call("worker", http.MethodPost, "/v1/jobs/"+expired.ID+"/leases/"+lease.LeaseID+"/"+action, report, 503))
	}
	redacted("log", logs.String())
	if n := strings.Count(logs.String(), "KIQ quarantined"); n != 6 {
		t.Fatalf("%d log entries name the quarantine, want 6: %s", n, &logs)
	}
	if stats, err := engine.Stats(context.Background()); err != nil || stats.Quarantined != 3 {
		t.Fatalf("Stats after rejected actions: %+v %v", stats, err)
	}
}
