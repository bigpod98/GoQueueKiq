package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestEnqueueBoundaries(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			b, _ := sharedBackends(t, kind)
			e := server.NewEngine(server.Config{Backend: b})
			creds, token := regressionCredentials(t, "admin", false)
			h := httptest.NewServer(server.NewHandler(e, creds, nil))
			t.Cleanup(h.Close)
			c, err := client.New(h.URL, token, client.Options{AllowHTTP: true})
			if err != nil {
				t.Fatal(err)
			}
			parse := func(value string) *time.Time {
				stamp, err := time.Parse(time.RFC3339Nano, value)
				if err != nil {
					t.Fatal(err)
				}
				return &stamp
			}

			// Mix container types and escaped string content that resembles
			// further nesting. The innermost object is the last level.
			args := strings.Repeat("[", kiq.MaxArgsDepth-1) + `{"\\\"[{":"{}"}` + strings.Repeat("]", kiq.MaxArgsDepth-1)
			for _, bad := range []kiq.EnqueueRequest{
				{Args: json.RawMessage("[" + args + "]")},
				{RunAt: parse("9999-12-31T23:59:59-23:00")},
				{RunAt: parse("0000-01-01T00:00:00+00:01")},
			} {
				bad.Queue, bad.Type = "q", "t"
				var invalid *server.InvalidError
				if _, err := e.Enqueue(ctx, bad); !errors.As(err, &invalid) {
					t.Fatalf("engine accepted invalid input or returned wrong error: %v", err)
				}
				var apiErr *client.Error
				if _, err := c.Enqueue(ctx, bad); !errors.As(err, &apiErr) || apiErr.Status != 400 || apiErr.Code != kiq.CodeInvalidRequest {
					t.Fatalf("HTTP validation: %v", err)
				}
			}
			stats, err := e.Stats(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for state, count := range stats.States {
				if count != 0 {
					t.Fatalf("rejected enqueue created %d %s job(s)", count, state)
				}
			}

			stamp := parse("9999-12-31T00:59:59.999999-23:00")
			want := stamp.UTC().Truncate(time.Millisecond)
			created, err := c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", RunAt: stamp})
			if err != nil || !created.Created || created.Job.RunAt != want {
				t.Fatalf("enqueue at maximum timestamp: %v, %v", created.Job.RunAt, err)
			}
			scheduled, err := c.List(ctx, client.ListOptions{State: kiq.StateScheduled})
			if err != nil || len(scheduled.Jobs) != 1 || scheduled.Jobs[0].RunAt != want {
				t.Fatalf("list at maximum timestamp: %+v, %v", scheduled, err)
			}

			created, err = c.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", Args: json.RawMessage(args)})
			if err != nil || !created.Created || string(created.Job.Args) != args {
				t.Fatalf("enqueue at maximum depth: %v", err)
			}
			job, err := c.Get(ctx, created.Job.ID)
			if err != nil || string(job.Args) != args {
				t.Fatalf("get at maximum depth: %v", err)
			}
			listed, err := c.List(ctx, client.ListOptions{State: kiq.StatePending})
			if err != nil || len(listed.Jobs) != 1 || string(listed.Jobs[0].Args) != args {
				t.Fatalf("list at maximum depth: %v", err)
			}
			lease, err := c.Fetch(ctx, kiq.FetchRequest{Queues: []string{"q"}})
			if err != nil || lease == nil || string(lease.Job.Args) != args {
				t.Fatalf("fetch at maximum depth: %v", err)
			}
		})
	}
}

func TestUnencodableStoredJobReturnsUnavailable(t *testing.T) {
	b := memory.New()
	now := time.Now().UTC().Truncate(time.Millisecond)
	job := kiq.Job{
		ID: "unencodable", Type: "t", Queue: "q", State: kiq.StateScheduled,
		CreatedAt: now, RunAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	if _, _, err := b.Enqueue(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	e := server.NewEngine(server.Config{Backend: b})
	creds, token := regressionCredentials(t, "producer", false)
	w := request(server.NewHandler(e, creds, nil), token, http.MethodGet, "/v1/jobs/"+job.ID, nil)
	var failure kiq.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Error != kiq.CodeUnavailable || w.Code != http.StatusServiceUnavailable {
		t.Fatalf("unencodable stored job: %d %s, %v", w.Code, w.Body, err)
	}
}

func TestListEncodingErrorRedactsStoredData(t *testing.T) {
	b := memory.New()
	now := time.Now().UTC().Truncate(time.Millisecond)
	// Bypass enqueue validation to model damage after storage. The JSON
	// encoder includes the offending byte in its error message.
	job := kiq.Job{
		ID: "damaged-job", Type: "t", Queue: "q", State: kiq.StatePending,
		CreatedAt: now, RunAt: now, Args: json.RawMessage("private-broken"),
	}
	if _, _, err := b.Enqueue(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	var logs strings.Builder
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	e := server.NewEngine(server.Config{Backend: b, Log: log})
	creds, token := regressionCredentials(t, "admin", false)
	w := request(server.NewHandler(e, creds, log), token, http.MethodGet, "/v1/jobs?state=pending", nil)
	if w.Code != http.StatusServiceUnavailable || w.Body.String() != `{"error":"unavailable"}`+"\n" {
		t.Fatalf("list response: %d %s", w.Code, w.Body)
	}
	var entry struct{ Error string }
	if err := json.Unmarshal([]byte(logs.String()), &entry); err != nil || entry.Error != "cannot encode job for list" {
		t.Fatalf("unexpected list diagnostic: %s", logs.String())
	}
}
