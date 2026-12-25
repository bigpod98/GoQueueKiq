package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func TestLeaseEndpointExistenceAndScope(t *testing.T) {
	for operation, body := range map[string]string{
		"heartbeat": `{"leaseSeconds":60}`, "complete": `{}`,
		"fail": `{"code":"error","retryable":true}`, "defer": `{"code":"busy"}`,
	} {
		for _, scenario := range []string{"missing", "wrong-lease", "wrong-holder", "expired", "deleted", "pruned", "held-outside-scope"} {
			t.Run(operation+"/"+scenario, func(t *testing.T) {
				ctx := context.Background()
				clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
				e := server.NewEngine(server.Config{Backend: memory.New(), Now: clock.Now})
				creds, token := regressionCredentials(t, "worker", true) // only public
				h := server.NewHandler(e, creds, nil)
				job, err := e.Enqueue(ctx, kiq.EnqueueRequest{Queue: "private", Type: "t"})
				if err != nil {
					t.Fatal(err)
				}
				// Issued before narrowing the holder's scope, or to another worker.
				holder := "test"
				if scenario == "wrong-holder" {
					holder = "other"
				}
				lease, err := e.Fetch(ctx, holder, kiq.FetchRequest{Queues: []string{"private"}})
				if err != nil || lease == nil {
					t.Fatalf("fetch: %+v %v", lease, err)
				}
				id, leaseID := job.Job.ID, lease.LeaseID
				wantStatus, wantCode := http.StatusConflict, kiq.CodeLeaseLost
				switch scenario {
				case "missing":
					id = "missing"
					wantStatus, wantCode = http.StatusNotFound, kiq.CodeNotFound
				case "wrong-lease":
					leaseID = "wrong"
				case "expired":
					clock.Set(lease.Deadline)
				case "deleted", "pruned":
					if err := e.Complete(ctx, backend.LeaseRef{JobID: id, LeaseID: leaseID, WorkerID: holder}); err != nil {
						t.Fatal(err)
					}
					if scenario == "deleted" {
						if err := e.Delete(ctx, id); err != nil {
							t.Fatal(err)
						}
					} else {
						clock.Set(clock.Now().Add(server.DefaultCompletedRetention + time.Millisecond))
						if result, err := e.Tick(ctx); err != nil || result.Pruned != 1 {
							t.Fatalf("prune: %+v %v", result, err)
						}
					}
					wantStatus, wantCode = http.StatusNotFound, kiq.CodeNotFound
				case "held-outside-scope":
					wantStatus = http.StatusOK
					if operation == "complete" {
						wantStatus = http.StatusNoContent
					}
				}
				w := request(h, token, "POST", "/v1/jobs/"+id+"/leases/"+leaseID+"/"+operation, strings.NewReader(body))
				if w.Code != wantStatus {
					t.Fatalf("status %d: %s, want %d", w.Code, w.Body, wantStatus)
				}
				if wantStatus >= 400 {
					var failure kiq.ErrorResponse
					if err := json.Unmarshal(w.Body.Bytes(), &failure); err != nil || failure.Error != wantCode || w.Header().Get("Content-Type") != "application/json" {
						t.Fatalf("error %s: %v, want %s", w.Body, err, wantCode)
					}
				}
			})
		}
	}
}

func TestRoutingErrorsContract(t *testing.T) {
	creds, token := regressionCredentials(t, "worker", false)
	h := server.NewHandler(server.NewEngine(server.Config{Backend: memory.New()}), creds, nil)
	for _, auth := range []string{"", token} {
		for _, tc := range []struct {
			method, path string
			status       int
			allow        string
		}{
			{"GET", "/v1/unknown", http.StatusNotFound, ""},
			{"GET", "/v1/fetch", http.StatusMethodNotAllowed, "POST"},
			{"PUT", "/v1/jobs/job/leases/lease/complete", http.StatusMethodNotAllowed, "POST"},
			{"POST", "/v1/queues/q", http.StatusMethodNotAllowed, "GET, HEAD"},
		} {
			w := request(h, auth, tc.method, tc.path, nil)
			if w.Code != tc.status || w.Header().Get("Content-Type") != "text/plain; charset=utf-8" || w.Header().Get("Allow") != tc.allow || json.Valid(w.Body.Bytes()) {
				t.Fatalf("%s %s: status %d headers %v body %s", tc.method, tc.path, w.Code, w.Header(), w.Body)
			}
			if w.Header().Get("WWW-Authenticate") != "" || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
				t.Fatalf("routing response headers: %v", w.Header())
			}
		}
	}
}

func TestHTTPZeroRequestDefaults(t *testing.T) {
	ctx := context.Background()
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	e := server.NewEngine(server.Config{Backend: memory.New(), Now: clock.Now})
	creds, token := regressionCredentials(t, "admin", false)
	h := server.NewHandler(e, creds, nil)
	for _, fields := range []string{"", `,"maxAttempts":0,"maxDeferrals":0,"timeoutSeconds":0`} {
		w := request(h, token, "POST", "/v1/jobs", strings.NewReader(`{"queue":"public","type":"t"`+fields+`}`))
		var enqueued kiq.EnqueueResponse
		if err := json.Unmarshal(w.Body.Bytes(), &enqueued); err != nil || w.Code != 201 || enqueued.Job.MaxAttempts != kiq.DefaultMaxAttempts || enqueued.Job.MaxDeferrals != kiq.DefaultMaxDeferrals || enqueued.Job.TimeoutSeconds != 0 {
			t.Fatalf("enqueue defaults: %d %s %v", w.Code, w.Body, err)
		}
	}
	w := request(h, token, "GET", "/v1/jobs?state=pending&limit=0", nil)
	var listed kiq.JobList
	if err := json.Unmarshal(w.Body.Bytes(), &listed); err != nil || w.Code != 200 || len(listed.Jobs) != 2 {
		t.Fatalf("list defaults: %d %s %v", w.Code, w.Body, err)
	}
	w = request(h, token, "POST", "/v1/fetch", strings.NewReader(`{"queues":["public"],"leaseSeconds":0,"waitSeconds":0}`))
	var lease kiq.Lease
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || w.Code != 200 || !lease.Deadline.Equal(clock.Now().Add(kiq.DefaultLeaseSeconds*time.Second)) {
		t.Fatalf("fetch defaults: %d %s %v", w.Code, w.Body, err)
	}
	for _, body := range []string{`{}`, `{"leaseSeconds":0}`} {
		w := request(h, token, "POST", "/v1/jobs/"+lease.Job.ID+"/leases/"+lease.LeaseID+"/heartbeat", strings.NewReader(body))
		if w.Code != 400 || !strings.Contains(w.Body.String(), kiq.CodeInvalidRequest) {
			t.Fatalf("heartbeat accepted missing/zero duration: %d %s", w.Code, w.Body)
		}
	}
	job, err := e.Get(ctx, lease.Job.ID)
	if err != nil || job.LeaseDeadline == nil || !job.LeaseDeadline.Equal(lease.Deadline) {
		t.Fatalf("invalid heartbeats changed deadline: %+v %v", job, err)
	}
}
