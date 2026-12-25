package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
	"github.com/redis/go-redis/v9"
)

func regressionCredentials(t *testing.T, role string, scoped bool) (*server.Credentials, string) {
	t.Helper()
	token := strings.Repeat("Ab", 16)
	queues := `[]`
	if scoped {
		queues = `["public"]`
	}
	credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(`{"credentials":[{"id":"test","tokenSha256":%q,"roles":[%q],"queues":%s}]}`, server.HashToken(token), role, queues)))
	if err != nil {
		t.Fatal(err)
	}
	return credentials, token
}

func request(h http.Handler, token, method, path string, body io.Reader) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, body)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestEnqueueUniqueVisibility(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			var b backend.Backend = memory.New()
			if kind == "redis" {
				rawURL := os.Getenv("KIQ_TEST_REDIS_URL")
				if rawURL == "" {
					t.Skip("KIQ_TEST_REDIS_URL is not set")
				}
				options, err := redis.ParseURL(rawURL)
				if err != nil {
					t.Fatal(err)
				}
				rc := redis.NewClient(options)
				prefix := "{kiq-http-test-" + kiq.NewToken() + "}:"
				t.Cleanup(func() {
					keys, err := rc.Keys(context.Background(), prefix+"*").Result()
					if err != nil {
						t.Error(err)
					}
					if len(keys) > 0 {
						if err := rc.Del(context.Background(), keys...).Err(); err != nil {
							t.Error(err)
						}
					}
					_ = rc.Close()
				})
				b = redisbackend.New(rc, redisbackend.Options{Prefix: prefix})
			}
			e := server.NewEngine(server.Config{Backend: b})
			original, err := e.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "private", Type: "secret", UniqueKey: "global", Args: json.RawMessage(`{"secret":true}`)})
			if err != nil {
				t.Fatal(err)
			}
			creds, token := regressionCredentials(t, "producer", true)
			h := server.NewHandler(e, creds, nil)
			w := request(h, token, "POST", "/v1/jobs", strings.NewReader(`{"queue":"public","type":"t","uniqueKey":"global"}`))
			if w.Code != 404 || strings.Contains(w.Body.String(), original.Job.ID) || strings.Contains(w.Body.String(), "secret") {
				t.Fatalf("disclosure: %d %s", w.Code, w.Body)
			}
			var failure kiq.ErrorResponse
			_ = json.Unmarshal(w.Body.Bytes(), &failure)
			if failure.Error != kiq.CodeNotFound {
				t.Fatalf("error: %+v", failure)
			}
			list, err := e.List(context.Background(), backend.ListQuery{State: kiq.StatePending})
			if err != nil || len(list.Jobs) != 1 {
				t.Fatalf("duplicate created: %+v %v", list, err)
			}
			globalCreds, globalToken := regressionCredentials(t, "producer", false)
			w = request(server.NewHandler(e, globalCreds, nil), globalToken, "POST", "/v1/jobs", strings.NewReader(`{"queue":"public","type":"t","uniqueKey":"global"}`))
			var result kiq.EnqueueResponse
			err = json.Unmarshal(w.Body.Bytes(), &result)
			if w.Code != 200 || err != nil || result.Created || result.Job.ID != original.Job.ID {
				t.Fatalf("authorized dedup: %d %s %v", w.Code, w.Body, err)
			}
		})
	}
}

// quarantineBackend reports damaged records, which memory never has.
type quarantineBackend struct{ backend.Backend }

func (b quarantineBackend) Stats(ctx context.Context) (kiq.Stats, error) {
	stats, err := b.Backend.Stats(ctx)
	stats.Quarantined = 7
	return stats, err
}

func TestObservabilityScopeMatrix(t *testing.T) {
	e := server.NewEngine(server.Config{Backend: quarantineBackend{memory.New()}})
	ctx := context.Background()
	public, _ := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "public", Type: "t"})
	private, _ := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "private", Type: "t"})
	_, err := e.Fetch(ctx, "private-worker", kiq.FetchRequest{Queues: []string{"private"}, Instance: "private-instance"})
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"producer", "admin", "metrics"} {
		for _, scoped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/scoped=%v", role, scoped), func(t *testing.T) {
				creds, token := regressionCredentials(t, role, scoped)
				h := server.NewHandler(e, creds, nil)
				for _, path := range []string{"/metrics", "/v1/queues", "/v1/stats", "/v1/workers"} {
					want := 403
					if !scoped && (role == "admin" || (role == "metrics" && path == "/metrics")) {
						want = 200
					}
					w := request(h, token, "GET", path, nil)
					if w.Code != want {
						t.Fatalf("%s: %d %s want %d", path, w.Code, w.Body, want)
					}
					if want == 403 && (strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), "processed") || strings.Contains(w.Body.String(), "quarantine")) {
						t.Fatalf("leaked observability: %s", w.Body)
					}
					for observer, count := range map[string]string{"/v1/stats": `"quarantined":7`, "/metrics": "\nkiq_quarantined_jobs 7\n"} {
						if want == 200 && path == observer && !strings.Contains(w.Body.String(), count) {
							t.Fatalf("%s lacks %q: %s", path, count, w.Body)
						}
					}
					if want == 200 && path == "/v1/workers" && !strings.Contains(w.Body.String(), "private-instance") {
						t.Fatalf("missing global worker: %s", w.Body)
					}
				}
				for _, job := range []kiq.Job{public.Job, private.Job} {
					want := 200
					if role == "metrics" {
						want = 403
					} else if scoped && job.Queue == "private" {
						want = 404
					}
					w := request(h, token, "GET", "/v1/jobs/"+job.ID, nil)
					if w.Code != want {
						t.Fatalf("get %s: %d want %d", job.Queue, w.Code, want)
					}
					// Check the visibility guard before admin mutations, without changing job state.
					if job.Queue == "private" && scoped {
						for _, action := range []struct{ method, path string }{{"POST", "/v1/jobs/" + job.ID + "/retry"}, {"DELETE", "/v1/jobs/" + job.ID}} {
							expected := 403
							if role == "admin" {
								expected = 404
							}
							w = request(h, token, action.method, action.path, strings.NewReader(`{}`))
							if w.Code != expected {
								t.Fatalf("hidden mutation: %d want %d", w.Code, expected)
							}
						}
					}
				}
			})
		}
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("reader failed") }

func TestStrictRequestJSON(t *testing.T) {
	for _, tc := range []struct {
		name, tail string
		body       io.Reader
		want       int
	}{
		{name: "closing object", tail: "}", want: 400}, {name: "closing array", tail: "]", want: 400}, {name: "second value", tail: " {}", want: 400}, {name: "garbage", tail: " garbage", want: 400}, {name: "whitespace", tail: " \n\t", want: 201},
		{name: "too large", body: strings.NewReader(strings.Repeat(" ", 2*kiq.DefaultArgsLimit)), want: 413}, {name: "read failure", body: failingReader{}, want: 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := server.NewEngine(server.Config{Backend: memory.New()})
			creds, token := regressionCredentials(t, "producer", false)
			body := tc.body
			if body == nil {
				body = strings.NewReader(`{"queue":"public","type":"t"}` + tc.tail)
			}
			w := request(server.NewHandler(e, creds, nil), token, "POST", "/v1/jobs", body)
			if w.Code != tc.want {
				t.Fatalf("%d %s want %d", w.Code, w.Body, tc.want)
			}
			if tc.want != 201 {
				var failure kiq.ErrorResponse
				_ = json.Unmarshal(w.Body.Bytes(), &failure)
				if failure.Error != kiq.CodeInvalidRequest {
					t.Fatalf("%+v", failure)
				}
			}
			list, err := e.List(context.Background(), backend.ListQuery{State: kiq.StatePending})
			want := 0
			if tc.want == 201 {
				want = 1
			}
			if err != nil || len(list.Jobs) != want {
				t.Fatalf("jobs=%+v err=%v", list, err)
			}
		})
	}
}

func TestEngineJSONArgs(t *testing.T) {
	for _, raw := range []string{"", "null", "{}", "[]", "true", "1", `"hello"`, "  {}  ", " ", "\t\n", "{", "{} {}"} {
		t.Run(raw, func(t *testing.T) {
			e := server.NewEngine(server.Config{Backend: memory.New()})
			response, err := e.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "q", Type: "t", Args: json.RawMessage(raw)})
			valid := raw == "" || json.Valid([]byte(raw))
			if valid {
				if err != nil {
					t.Fatal(err)
				}
				if raw == "" && string(response.Job.Args) != "null" {
					t.Fatal("default args not null")
				}
			} else {
				var invalid *server.InvalidError
				if !errors.As(err, &invalid) {
					t.Fatalf("invalid args accepted: %+v %v", response, err)
				}
			}
			list, _ := e.List(context.Background(), backend.ListQuery{State: kiq.StatePending})
			want := 0
			if valid {
				want = 1
			}
			if len(list.Jobs) != want {
				t.Fatalf("stored invalid args: %+v", list)
			}
		})
	}
}

func TestBearerScheme(t *testing.T) {
	creds, token := regressionCredentials(t, "producer", false)
	h := server.NewHandler(server.NewEngine(server.Config{Backend: memory.New()}), creds, nil)
	for _, header := range []string{"Bearer " + token, "bearer " + token, "bEaReR " + token, "Bearer " + strings.ToLower(token), "Bearer  " + token, "Bearer\t" + token, "Bearer " + token + " ", "Bearer", "Basic " + token, ""} {
		r := httptest.NewRequest("GET", "/v1/jobs?state=pending", nil)
		r.Header.Set("Authorization", header)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		want := 401
		if header == "Bearer "+token || header == "bearer "+token || header == "bEaReR "+token {
			want = 200
		}
		if w.Code != want {
			t.Fatalf("header %q: %d want %d", header, w.Code, want)
		}
		if want == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("missing challenge")
		}
	}
}

type failingCompleteBackend struct{ backend.Backend }

func (b failingCompleteBackend) Complete(_ context.Context, lease backend.LeaseRef, _ time.Time) error {
	return fmt.Errorf("backend down for %s", lease.LeaseID)
}

func TestLeasePathLogRedaction(t *testing.T) {
	var logs bytes.Buffer
	creds, token := regressionCredentials(t, "worker", false)
	h := server.NewHandler(server.NewEngine(server.Config{Backend: failingCompleteBackend{memory.New()}}), creds, slog.New(slog.NewTextHandler(&logs, nil)))
	lease := strings.Repeat("deadbeef", 8)
	w := request(h, token, "POST", "/v1/jobs/job/leases/"+lease+"/complete", strings.NewReader(`{}`))
	if w.Code != 503 || strings.Contains(logs.String(), lease) || !strings.Contains(logs.String(), "{lease}") {
		t.Fatalf("status %d logs %s", w.Code, &logs)
	}
}
