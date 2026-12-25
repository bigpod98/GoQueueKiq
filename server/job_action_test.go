package server_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestCancelRetryRequestBodies(t *testing.T) {
	const argsLimit = 1024
	const bodyLimit = argsLimit + 64<<10
	for _, action := range []struct {
		name, role string
		active     bool
		wantState  kiq.State
	}{
		{name: "cancel", role: "producer", wantState: kiq.StateCancelled},
		{name: "cancel", role: "producer", active: true, wantState: kiq.StateActive},
		{name: "retry", role: "admin", wantState: kiq.StatePending},
	} {
		name := action.name
		if action.active {
			name += " active"
		}
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				name, body string
				readFails  bool
				want       int
			}{
				{name: "empty object", body: `{}`, want: http.StatusOK},
				{name: "whitespace", body: " \n{ \t} \n", want: http.StatusOK},
				{name: "at limit", body: `{}` + strings.Repeat(" ", bodyLimit-2), want: http.StatusOK},
				{name: "missing body", want: http.StatusBadRequest},
				{name: "whitespace only", body: " \t\n", want: http.StatusBadRequest},
				{name: "null", body: `null`, want: http.StatusBadRequest},
				{name: "array", body: `[]`, want: http.StatusBadRequest},
				{name: "string", body: `""`, want: http.StatusBadRequest},
				{name: "number", body: `1`, want: http.StatusBadRequest},
				{name: "boolean", body: `false`, want: http.StatusBadRequest},
				{name: "unknown field", body: `{"reason":"stop"}`, want: http.StatusBadRequest},
				{name: "malformed", body: `{`, want: http.StatusBadRequest},
				{name: "trailing value", body: `{} {}`, want: http.StatusBadRequest},
				{name: "trailing null", body: `{} null`, want: http.StatusBadRequest},
				{name: "trailing garbage", body: `{} garbage`, want: http.StatusBadRequest},
				{name: "trailing delimiter", body: `{}}`, want: http.StatusBadRequest},
				{name: "over limit", body: `{}` + strings.Repeat(" ", bodyLimit-1), want: http.StatusRequestEntityTooLarge},
				{name: "read failure", readFails: true, want: http.StatusBadRequest},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					e := server.NewEngine(server.Config{Backend: memory.New(), ArgsLimit: argsLimit})
					response, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "public", Type: "t", UniqueKey: "key"})
					if err != nil {
						t.Fatal(err)
					}
					id := response.Job.ID
					if action.active {
						if lease, err := e.Fetch(ctx, "worker", kiq.FetchRequest{Queues: []string{"public"}, Instance: "test"}); err != nil || lease == nil {
							t.Fatalf("fetch: %+v %v", lease, err)
						}
					}
					if action.name == "retry" {
						if _, err := e.Cancel(ctx, id); err != nil {
							t.Fatal(err)
						}
					}
					before, err := e.Get(ctx, id)
					if err != nil {
						t.Fatal(err)
					}
					creds, token := regressionCredentials(t, action.role, false)
					var body io.Reader = strings.NewReader(tc.body)
					if tc.readFails {
						body = failingReader{}
					}
					w := request(server.NewHandler(e, creds, nil), token, http.MethodPost, "/v1/jobs/"+id+"/"+action.name, body)
					if w.Code != tc.want {
						t.Fatalf("status %d, want %d: %s", w.Code, tc.want, w.Body)
					}
					after, err := e.Get(ctx, id)
					if err != nil {
						t.Fatal(err)
					}
					if tc.want != http.StatusOK {
						var failure kiq.ErrorResponse
						if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Error != kiq.CodeInvalidRequest {
							t.Fatalf("error response: %s (%v)", w.Body, err)
						}
						if !reflect.DeepEqual(before, after) {
							t.Fatalf("invalid request changed job: before %+v, after %+v", before, after)
						}
						return
					}
					var result kiq.Job
					if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.ID != after.ID || result.State != after.State || result.CancelRequested != after.CancelRequested {
						t.Fatalf("job response: %s (%v)", w.Body, err)
					}
					if after.State != action.wantState || (action.active && !after.CancelRequested) {
						t.Fatalf("action did not take effect: %+v", after)
					}
				})
			}
		})
	}
}

func TestCompleteRequiresEmptyObject(t *testing.T) {
	ctx := context.Background()
	e := server.NewEngine(server.Config{Backend: memory.New(), ArgsLimit: 1024})
	if _, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: "key"}); err != nil {
		t.Fatal(err)
	}
	lease, err := e.Fetch(ctx, "test", kiq.FetchRequest{Queues: []string{"q"}})
	if err != nil || lease == nil {
		t.Fatalf("fetch: %v", err)
	}
	creds, token := regressionCredentials(t, "worker", false)
	h := server.NewHandler(e, creds, nil)
	path := "/v1/jobs/" + lease.Job.ID + "/leases/" + lease.LeaseID + "/complete"
	for _, tc := range []struct {
		body   string
		status int
	}{
		{"null", 400}, {"[]", 400}, {`{"reason":""}`, 400}, {"{} {}", 400},
		{"{}" + strings.Repeat(" ", 1024+64<<10), 413},
	} {
		w := request(h, token, http.MethodPost, path, strings.NewReader(tc.body))
		var failure kiq.ErrorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Error != kiq.CodeInvalidRequest || w.Code != tc.status {
			t.Fatalf("invalid completion: %d %s, %v", w.Code, w.Body, err)
		}
		job, err := e.GetByUniqueKey(ctx, "key")
		if err != nil || !reflect.DeepEqual(job, lease.Job) {
			t.Fatalf("invalid completion changed job: %+v, %v", job, err)
		}
	}
	w := request(h, token, http.MethodPost, path, strings.NewReader("{}"))
	job, err := e.Get(ctx, lease.Job.ID)
	if err != nil || w.Code != http.StatusNoContent || job.State != kiq.StateCompleted {
		t.Fatalf("valid completion: %d, %s, %v", w.Code, job.State, err)
	}
}
