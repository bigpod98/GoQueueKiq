package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestCredentialsRequireSingleDocument(t *testing.T) {
	token := strings.Repeat("a", 32)
	document := fmt.Sprintf(`{"credentials":[{"id":"test","tokenSha256":%q,"roles":["admin"]}]}`, server.HashToken(token))
	for _, suffix := range []string{"", " \n\t\r", `{}`, `null`, `garbage`, `{"credentials":`, ` true`} {
		t.Run(fmt.Sprintf("suffix=%q", suffix), func(t *testing.T) {
			credentials, err := server.ParseCredentials([]byte(document + suffix))
			if strings.TrimSpace(suffix) == "" {
				if err != nil || credentials.Authenticate(token) == nil {
					t.Fatalf("valid document: %v", err)
				}
			} else if err == nil || credentials != nil {
				t.Fatalf("accepted trailing data: %v", err)
			}
		})
	}
}

func TestUniqueKeysEngineAndQueryEncoding(t *testing.T) {
	ctx := context.Background()
	e := server.NewEngine(server.Config{Backend: memory.New()})
	creds, token := regressionCredentials(t, "producer", false)
	h := server.NewHandler(e, creds, nil)
	for _, key := range []string{"\xff", "bad\xc0\xaf", "\xe2\x82"} {
		if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: key}); err == nil {
			t.Fatalf("enqueue accepted %q", key)
		}
		if _, err := e.GetByUniqueKey(ctx, key); err == nil {
			t.Fatalf("lookup accepted %q", key)
		}
		w := request(h, token, "GET", "/v1/jobs/by-unique-key?key="+url.QueryEscape(key), nil)
		var failure kiq.ErrorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || w.Code != http.StatusBadRequest || failure.Error != kiq.CodeInvalidRequest {
			t.Fatalf("invalid query: %d %s (%v)", w.Code, w.Body, err)
		}
	}
	key := "映像:🎞:�"
	enqueued, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: key})
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: key})
	if err != nil || duplicate.Created || duplicate.Job.ID != enqueued.Job.ID {
		t.Fatalf("unique: %+v %v", duplicate, err)
	}
	w := request(h, token, "GET", "/v1/jobs/by-unique-key?key="+url.QueryEscape(key), nil)
	var got kiq.Job
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 || got.ID != enqueued.Job.ID || got.UniqueKey != key {
		t.Fatalf("unicode query: %d %s (%v)", w.Code, w.Body, err)
	}
}

func TestEnqueueUTF8(t *testing.T) {
	for _, kind := range []string{"memory", "redis"} {
		t.Run(kind, func(t *testing.T) {
			b, _ := sharedBackends(t, kind)
			e := server.NewEngine(server.Config{Backend: b})
			creds, token := regressionCredentials(t, "producer", false)
			h := server.NewHandler(e, creds, nil)
			ctx := t.Context()
			const key = "映像:�"
			const args = `{"text":"映像\u2603","escaped":"\\uFFFD"}`
			post := func(rawKey, rawArgs string) *strings.Reader {
				// Construct the wire bytes directly. Marshaling a Go string
				// would replace malformed bytes before the server sees them.
				return strings.NewReader(`{"queue":"q","type":"t","uniqueKey":"` + rawKey + `","args":` + rawArgs + `}`)
			}
			reject := func(rawKey, rawArgs string) {
				t.Helper()
				w := request(h, token, "POST", "/v1/jobs", post(rawKey, rawArgs))
				var failure kiq.ErrorResponse
				if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || w.Code != 400 || failure.Error != kiq.CodeInvalidRequest {
					t.Fatalf("malformed enqueue: %d %q (%v)", w.Code, w.Body.Bytes(), err)
				}
			}
			for _, bad := range []string{"\xff", "\xfe", "\xc0\xaf", "\xe2\x82"} {
				reject("映像:"+bad, args)
				raw := `{"nested":["` + bad + `"]}`
				reject(key, raw)
				var invalid *server.InvalidError
				if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", Args: json.RawMessage(raw)}); !errors.As(err, &invalid) {
					t.Fatalf("direct enqueue of %q: %v", raw, err)
				}
			}
			for _, bad := range []string{`\ud800`, `\udc80`, `\uDCFF`, `\ud800\u0041`, `\ud800\\udc00`, `\ud800x\udc00`, `\uD800\uD800\uDC00`} {
				reject("映像:"+bad, args)
			}
			if jobs, err := e.List(ctx, backend.ListQuery{State: kiq.StatePending}); err != nil || len(jobs.Jobs) != 0 {
				t.Fatalf("after rejected enqueues: %+v %v", jobs, err)
			}
			w := request(h, token, "POST", "/v1/jobs", post(key, args))
			var created kiq.EnqueueResponse
			if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil || w.Code != 201 || !created.Created || created.Job.UniqueKey != key {
				t.Fatalf("valid enqueue: %d %s (%v)", w.Code, w.Body, err)
			}
			// Neither malformed key may resolve to the legitimate U+FFFD holder.
			reject("映像:\xff", args)
			reject("映像:\xfe", args)
			reject(`映像:\udcff`, args)
			w = request(h, token, "POST", "/v1/jobs", post(`映像:\ufffd`, args))
			var duplicate kiq.EnqueueResponse
			if err := json.Unmarshal(w.Body.Bytes(), &duplicate); err != nil || w.Code != 200 || duplicate.Created || duplicate.Job.ID != created.Job.ID {
				t.Fatalf("escaped replacement character: %d %s (%v)", w.Code, w.Body, err)
			}
			const escapedArgs = `{"uniqueKey":"\udfff"}`
			w = request(h, token, "POST", "/v1/jobs", post(`\ud83d\uDE80:\\ud800:\uFFFD`, escapedArgs))
			var other kiq.EnqueueResponse
			if err := json.Unmarshal(w.Body.Bytes(), &other); err != nil || w.Code != 201 || other.Job.UniqueKey != `🚀:\ud800:�` || string(other.Job.Args) != escapedArgs {
				t.Fatalf("paired surrogates and literal escapes: %d %s (%v)", w.Code, w.Body, err)
			}
			w = request(h, token, "GET", "/v1/jobs/by-unique-key?key="+url.QueryEscape(key), nil)
			var got kiq.Job
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 || got.ID != created.Job.ID || got.UniqueKey != key || string(got.Args) != args {
				t.Fatalf("valid lookup: %d %s (%v)", w.Code, w.Body, err)
			}
		})
	}
}

func TestHeartbeatMessageWithProgressContract(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	e := server.NewEngine(server.Config{Backend: memory.New(), Now: clock.Now})
	creds, token := regressionCredentials(t, "worker", false)
	h := server.NewHandler(e, creds, nil)
	if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
		t.Fatal(err)
	}
	lease, err := e.Fetch(ctx, "test", kiq.FetchRequest{Queues: []string{"q"}})
	if err != nil || lease == nil {
		t.Fatalf("fetch: %+v %v", lease, err)
	}
	path := "/v1/jobs/" + lease.Job.ID + "/leases/" + lease.LeaseID + "/heartbeat"
	var previous *kiq.Progress
	for _, step := range []struct {
		body     string
		fraction float64
		message  string
		update   bool
	}{
		{`{"leaseSeconds":60,"message":"ignored"}`, 0, "", false},
		{`{"leaseSeconds":60,"progress":0.5,"message":"encoding"}`, 0.5, "encoding", true},
		{`{"leaseSeconds":60,"message":"still ignored"}`, 0.5, "encoding", false},
		{`{"leaseSeconds":60,"progress":0.75}`, 0.75, "", true},
	} {
		clock.Set(clock.Now().Add(time.Second))
		w := request(h, token, "POST", path, strings.NewReader(step.body))
		if w.Code != 200 {
			t.Fatalf("heartbeat: %d %s", w.Code, w.Body)
		}
		job, err := e.Get(ctx, lease.Job.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !job.LeaseDeadline.Equal(clock.Now().Add(60 * time.Second)) {
			t.Fatal("lease not renewed")
		}
		if step.update {
			if job.Progress == nil || job.Progress.Fraction != step.fraction || job.Progress.Message != step.message || !job.Progress.UpdatedAt.Equal(clock.Now()) {
				t.Fatalf("progress: %+v", job.Progress)
			}
		} else if !reflect.DeepEqual(previous, job.Progress) {
			t.Fatalf("message-only changed progress: %+v", job.Progress)
		}
		previous = job.Progress
	}
	before, err := e.Get(ctx, lease.Job.ID)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(kiq.HeartbeatRequest{LeaseSeconds: 60, Message: strings.Repeat("x", server.MaxMessageLength+1)})
	if err != nil {
		t.Fatal(err)
	}
	w := request(h, token, "POST", path, strings.NewReader(string(body)))
	var failure kiq.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || w.Code != 400 || failure.Error != kiq.CodeInvalidRequest {
		t.Fatalf("message-only validation: %d %s (%v)", w.Code, w.Body, err)
	}
	after, err := e.Get(ctx, lease.Job.ID)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("invalid message-only heartbeat changed job: %+v %v", after, err)
	}
}

func TestEngineMessageDiagnostics(t *testing.T) {
	ctx := context.Background()
	operations := map[string]func(*server.Engine, backend.LeaseRef, string) error{
		"heartbeat": func(e *server.Engine, lease backend.LeaseRef, message string) error {
			_, err := e.Heartbeat(ctx, lease, kiq.HeartbeatRequest{LeaseSeconds: 60, Message: message})
			return err
		},
		"fail": func(e *server.Engine, lease backend.LeaseRef, message string) error {
			_, err := e.Fail(ctx, lease, kiq.FailRequest{Code: "error", Message: message})
			return err
		},
		"defer": func(e *server.Engine, lease backend.LeaseRef, message string) error {
			_, err := e.Defer(ctx, lease, kiq.DeferRequest{Code: "busy", Message: message})
			return err
		},
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			e := server.NewEngine(server.Config{Backend: memory.New()})
			if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t"}); err != nil {
				t.Fatal(err)
			}
			lease, err := e.Fetch(ctx, "test", kiq.FetchRequest{Queues: []string{"q"}})
			if err != nil || lease == nil {
				t.Fatalf("fetch: %+v %v", lease, err)
			}
			ref := backend.LeaseRef{JobID: lease.Job.ID, LeaseID: lease.LeaseID, WorkerID: "test"}
			before, err := e.Get(ctx, lease.Job.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct{ message, diagnostic string }{
				{"bad\xff", "message must be valid UTF-8"},
				{strings.Repeat("é", server.MaxMessageLength+1), "message must be at most 1000 characters"},
			} {
				err := operation(e, ref, tc.message)
				var invalid *server.InvalidError
				if !errors.As(err, &invalid) || err.Error() != tc.diagnostic {
					t.Fatalf("diagnostic: %v", err)
				}
				after, err := e.Get(ctx, lease.Job.ID)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("invalid message mutated job: %+v %v", after, err)
				}
			}
			if err := operation(e, ref, strings.Repeat("é", server.MaxMessageLength)); err != nil {
				t.Fatalf("valid multibyte boundary: %v", err)
			}
		})
	}
}
