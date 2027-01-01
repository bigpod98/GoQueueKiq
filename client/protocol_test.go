package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestEndpointSuccessContracts(t *testing.T) {
	id := strings.Repeat("a", 32)
	job := `{"id":"` + id + `","queue":"q","type":"t","state":"active"}`
	deadline := `"2026-01-01T00:00:00Z"` // Past server time is valid under clock skew.
	lease := `{"job":` + job + `,"leaseId":"` + strings.Repeat("b", 64) + `","deadline":` + deadline + `,"heartbeatSeconds":3}`
	schedule := `{"name":"audit","queue":"q","type":"t","paused":false,"intervalSeconds":60,"skipMissed":false,"allowOverlap":false,"nextRun":` + deadline + `}`
	tests := []struct {
		name     string
		call     func(*Client) error
		good     string
		statuses []int
		bad      []string
	}{
		{"fetch", func(c *Client) error { _, e := c.Fetch(context.Background(), kiq.FetchRequest{}); return e }, lease, []int{200, 204}, []string{
			strings.Replace(lease, `"job":`+job, `"job":null`, 1),
			strings.Replace(lease, strings.Repeat("b", 64), "", 1),
			strings.Replace(lease, `"deadline":`+deadline, `"deadline":null`, 1),
			strings.Replace(lease, `"heartbeatSeconds":3`, `"heartbeatSeconds":0`, 1),
			strings.Replace(lease, `"active"`, `"pending"`, 1),
			strings.Replace(lease, id, "invalid", 1),
		}},
		{"heartbeat", func(c *Client) error {
			_, e := c.Heartbeat(context.Background(), id, "secret", kiq.HeartbeatRequest{LeaseSeconds: 15})
			return e
		}, `{"deadline":` + deadline + `,"cancel":false}`, []int{200}, []string{`{"deadline":` + deadline + `}`, `{"cancel":false}`, `{"deadline":` + deadline + `,"cancel":null}`, `{"deadline":` + deadline + `,"cancel":false,"stale":null}`, `{"deadline":"0001-01-01T00:00:00Z","cancel":false}`}},
		{"fail", func(c *Client) error { _, e := c.Fail(context.Background(), id, "secret", kiq.FailRequest{}); return e }, `{"state":"retrying"}`, []int{200}, []string{`{"state":"pending"}`, `{"state":"active"}`, `{"state":"completed"}`, `{"state":"deferred"}`, `{"state":null}`}},
		{"defer", func(c *Client) error {
			_, e := c.Defer(context.Background(), id, "secret", kiq.DeferRequest{})
			return e
		}, `{"state":"deferred"}`, []int{200}, []string{`{"state":"retrying"}`, `{"state":"active"}`, `{"state":"completed"}`, `{"state":"pending"}`}},
		{"enqueue", func(c *Client) error { _, e := c.Enqueue(context.Background(), kiq.EnqueueRequest{}); return e }, `{"job":` + job + `,"created":false}`, []int{200}, []string{`{"job":` + job + `}`, `{"job":` + job + `,"created":null}`, `{"job":` + job + `,"created":true}`}},
		{"get", func(c *Client) error { _, e := c.Get(context.Background(), id); return e }, job, []int{200}, []string{strings.Replace(job, id, strings.Repeat("c", 32), 1)}},
		{"stats", func(c *Client) error { _, e := c.Stats(context.Background()); return e },
			`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":0}`, []int{200}, []string{
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":null}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":-1}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":"0"}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"Quarantined":-1}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":3,"QUARANTINED":0}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"Quarantined":0,"quarantined":3}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":7,"quarantined":0}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":null,"quarantined":0}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"quarantined":-1,"quarant\u0069ned":3}`,
				`{"states":{},"processed":1,"failed":0,"quarantined":0}`,
				`{"states":{},"processed":1,"failed":0,"deferred":0,"deferred":null}`,
			}},
		{"schedule", func(c *Client) error { _, e := c.ResumeSchedule(t.Context(), "audit"); return e }, schedule, []int{200}, []string{
			strings.Replace(schedule, "audit", "other", 1),
			strings.Replace(schedule, `"intervalSeconds":60`, `"intervalSeconds":2147483648`, 1),
			strings.Replace(schedule, `"nextRun"`, `"lastRun":`+deadline+`,"lastJobId":"bad","nextRun"`, 1),
			strings.Replace(schedule, `"nextRun"`, `"lastRun":`+deadline+`,"lastJobId":"`+strings.Repeat("x", 32)+`","nextRun"`, 1),
			strings.Replace(schedule, `"paused":false`, `"paused":null`, 1),
			strings.Replace(schedule, deadline, "null", 1),
			strings.Replace(schedule, `"intervalSeconds":60`, `"cron":"* * * * *"`, 1),
		}},
		{"schedules", func(c *Client) error { _, e := c.Schedules(t.Context()); return e }, `{"schedules":[` + schedule + `]}`, []int{200}, []string{
			`{"schedules":[{}]}`,
			`{"schedules":[` + schedule + "," + strings.Replace(schedule, `"paused":false,`, "", 1) + `]}`,
			`{"schedules":[` + strings.Replace(schedule, `"skipMissed":false`, `"skipMissed":null`, 1) + `]}`,
			`{"schedules":[` + strings.Replace(schedule, `"allowOverlap":false,`, "", 1) + `]}`,
		}},
		{"delete", func(c *Client) error { return c.Delete(context.Background(), id) }, "", []int{204}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, body := 200, tc.good
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status); _, _ = w.Write([]byte(body)) }))
			defer s.Close()
			c, e := New(s.URL, strings.Repeat("t", 32), Options{AllowHTTP: true})
			if e != nil {
				t.Fatal(e)
			}
			for _, code := range []int{200, 201, 202, 204, 206} {
				status = code
				body = tc.good
				want := false
				for _, allowed := range tc.statuses {
					want = want || allowed == code
				}
				if status == 204 {
					body = ""
				}
				e = tc.call(c)
				if (e == nil) != want {
					t.Fatalf("status %d: %v", code, e)
				}
				if e != nil && (!errors.Is(e, ErrProtocol) || Temporary(e)) {
					t.Fatalf("classification: %v", e)
				}
			}
			if tc.name == "delete" {
				return
			}
			status = 200
			for _, invalid := range append([]string{"", "null", "{}"}, tc.bad...) {
				body = invalid
				e = tc.call(c)
				if !errors.Is(e, ErrProtocol) || Temporary(e) {
					t.Errorf("body %s: %v", invalid, e)
				}
			}
		})
	}
}

// Servers that predate the quarantine count omit it.
func TestStatsQuarantineIsOptional(t *testing.T) {
	for suffix, want := range map[string]int64{
		"":                 0,
		`,"quarantined":3`: 3,
		`,"quarant\u0069ned":3,"futureField":true`:     3,
		`,"quarantined":3,"other":[{"quarantined":0}]`: 3,
		`,"other":{"quarantined":4}`:                   0,
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"states":{"pending":2},"processed":1,"failed":0,"deferred":0%s}`, suffix)
		}))
		c, err := New(s.URL, strings.Repeat("t", 32), Options{AllowHTTP: true})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := c.Stats(context.Background())
		s.Close()
		if err != nil || stats.Quarantined != want || stats.States[kiq.StatePending] != 2 {
			t.Errorf("%q: %+v %v", suffix, stats, err)
		}
	}
}

func TestValidSettlementOutcomes(t *testing.T) {
	for _, op := range []string{"fail", "defer"} {
		for _, state := range []string{"dead", "cancelled"} {
			t.Run(op+state, func(t *testing.T) {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, `{"state":%q}`, state) }))
				defer s.Close()
				c, _ := New(s.URL, strings.Repeat("t", 32), Options{AllowHTTP: true})
				var got kiq.State
				var err error
				if op == "fail" {
					got, err = c.Fail(context.Background(), "j", "l", kiq.FailRequest{})
				} else {
					got, err = c.Defer(context.Background(), "j", "l", kiq.DeferRequest{})
				}
				if err != nil || string(got) != state {
					t.Fatalf("%s %v", got, err)
				}
			})
		}
	}
}

func TestQueuePauseResponseValidation(t *testing.T) {
	for _, action := range []struct {
		name string
		call func(*Client, context.Context, string) (kiq.QueueStats, error)
	}{
		{"pause", (*Client).PauseQueue},
		{"resume", (*Client).ResumeQueue},
	} {
		for _, paused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/paused=%t", action.name, paused), func(t *testing.T) {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_ = json.NewEncoder(w).Encode(kiq.QueueStats{Name: action.name, Paused: paused})
				}))
				defer s.Close()
				c, err := New(s.URL, strings.Repeat("t", 32), Options{AllowHTTP: true})
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()
				if stats, err := c.Queue(ctx, action.name); err != nil || stats.Name != action.name || stats.Paused != paused {
					t.Errorf("Queue(%q) = %+v, %v", action.name, stats, err)
				}
				stats, err := action.call(c, ctx, action.name)
				if paused == (action.name == "pause") {
					if err != nil || stats.Paused != paused {
						t.Errorf("%s response with paused=%t: %+v, %v", action.name, paused, stats, err)
					}
				} else if !errors.Is(err, ErrProtocol) || Temporary(err) {
					t.Errorf("expected permanent protocol error for %s response with paused=%t, got %v", action.name, paused, err)
				}
			})
		}
	}
}

func TestCreatedTrueAndLocalLeaseMetadata(t *testing.T) {
	job := kiq.Job{ID: strings.Repeat("a", 32), Queue: "q", Type: "t", State: kiq.StateActive}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/jobs" {
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(kiq.EnqueueResponse{Job: job, Created: true})
			return
		}
		_ = json.NewEncoder(w).Encode(kiq.Lease{Job: job, LeaseID: strings.Repeat("b", 64), Deadline: time.Now().Add(-time.Hour), HeartbeatSeconds: 3})
	}))
	defer s.Close()
	c, _ := New(s.URL, strings.Repeat("t", 32), Options{AllowHTTP: true})
	if r, e := c.Enqueue(context.Background(), kiq.EnqueueRequest{}); e != nil || !r.Created {
		t.Fatalf("created: %+v %v", r, e)
	}
	if l, e := c.Fetch(context.Background(), kiq.FetchRequest{LeaseSeconds: 15}); e != nil || l.LocalDeadline.IsZero() || l.Job.LeaseID != l.LeaseID {
		t.Fatalf("lease: %+v %v", l, e)
	}
}
