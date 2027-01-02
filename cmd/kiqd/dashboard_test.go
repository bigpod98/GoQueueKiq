package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func dashboardToken(id string) string { return strings.Repeat(id[:1], 32) }

// startDashboard serves kiqd's handler with a job waiting in the "mail" queue.
func startDashboard(t *testing.T, mode string) (*httptest.Server, *server.Engine, *bytes.Buffer) {
	t.Helper()
	var entries []string
	for id, grants := range map[string]string{
		"admin:one": `"roles":["admin"]`, "operator": `"roles":["admin"]`, "scoped": `"roles":["admin"],"queues":["mail"]`,
		"producer": `"roles":["producer"]`, "metrics": `"roles":["metrics"]`,
	} {
		entries = append(entries, fmt.Sprintf(`{"id":%q,"tokenSha256":%q,%s}`, id, server.HashToken(dashboardToken(id)), grants))
	}
	credentials, err := server.ParseCredentials([]byte(`{"credentials":[` + strings.Join(entries, ",") + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	engine := server.NewEngine(server.Config{Backend: memory.New()})
	if _, err := engine.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "mail", Type: "mail.send"}); err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(withDashboard(mode, engine, server.NewHandler(engine, credentials, log), log))
	t.Cleanup(s.Close)
	return s, engine, &logs
}

func visit(t *testing.T, browser *http.Client, method, address, id, token string, form url.Values) (*http.Response, string) {
	t.Helper()
	r, err := http.NewRequest(method, address, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	if id != "" {
		r.SetBasicAuth(id, token)
	}
	if form != nil {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Origin", r.URL.Scheme+"://"+r.URL.Host)
	}
	response, err := browser.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response, string(body)
}

func TestDashboardRequiresUnrestrictedAdmin(t *testing.T) {
	s, engine, _ := startDashboard(t, dashboardReadWrite)
	for _, path := range []string{"/dashboard/", "/dashboard/jobs", "/dashboard/assets/style.css", "/dashboard/nope"} {
		for _, test := range []struct {
			id, token string
			status    int
		}{
			{"", "", 401}, {"operator", "", 401}, {"operator", dashboardToken("producer"), 401},
			{"producer", dashboardToken("operator"), 401}, {"operator", strings.Repeat("x", 32), 401},
			{"producer", dashboardToken("producer"), 403}, {"metrics", dashboardToken("metrics"), 403}, {"scoped", dashboardToken("scoped"), 403},
		} {
			response, body := visit(t, s.Client(), http.MethodGet, s.URL+path, test.id, test.token, nil)
			if response.StatusCode != test.status || strings.Contains(body, "mail") {
				t.Errorf("%s as %q: %d %s", path, test.id, response.StatusCode, body)
			}
			if challenge := response.Header.Get("WWW-Authenticate"); strings.HasPrefix(challenge, "Basic ") != (test.status == 401) {
				t.Errorf("%s as %q: challenge %q", path, test.id, challenge)
			}
		}
	}
	response, body := visit(t, s.Client(), http.MethodGet, s.URL+"/dashboard", "operator", dashboardToken("operator"), nil)
	if response.StatusCode != http.StatusOK || response.Request.URL.Path != "/dashboard/" || !strings.Contains(body, "mail") {
		t.Errorf("operator: %d at %s", response.StatusCode, response.Request.URL)
	}

	if resp, _ := visit(t, s.Client(), http.MethodGet, s.URL+"/dashboard/schedules", "admin%3Aone", dashboardToken("admin:one"), nil); resp.StatusCode != http.StatusOK {
		t.Errorf("admin with colon in ID: %d", resp.StatusCode)
	}

	// The API keeps its own authentication beside the dashboard.
	if response, _ := visit(t, s.Client(), http.MethodGet, s.URL+"/v1/queues", "operator", dashboardToken("operator"), nil); response.StatusCode != http.StatusUnauthorized {
		t.Errorf("the API accepts Basic credentials: %d", response.StatusCode)
	}
	c, err := client.New(s.URL, dashboardToken("operator"), client.Options{AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	if queues, err := c.Queues(context.Background()); err != nil || len(queues) != 1 {
		t.Errorf("API: %v, %v", queues, err)
	}
	if queue, err := engine.Queue(context.Background(), "mail"); err != nil || queue.Paused {
		t.Errorf("queue: %+v, %v", queue, err)
	}
}

func TestDashboardModes(t *testing.T) {
	operator := dashboardToken("operator")
	paused := func(engine *server.Engine) bool {
		t.Helper()
		queue, err := engine.Queue(context.Background(), "mail")
		if err != nil {
			t.Fatal(err)
		}
		return queue.Paused
	}
	t.Run("off", func(t *testing.T) {
		s, _, _ := startDashboard(t, dashboardOff)
		if response, _ := visit(t, s.Client(), http.MethodGet, s.URL+"/dashboard/", "operator", operator, nil); response.StatusCode != http.StatusNotFound {
			t.Errorf("status %d", response.StatusCode)
		}
	})
	t.Run("read-only", func(t *testing.T) {
		s, engine, _ := startDashboard(t, dashboardReadOnly)
		if response, body := visit(t, s.Client(), http.MethodGet, s.URL+"/dashboard/queues", "operator", operator, nil); response.StatusCode != http.StatusOK || strings.Contains(body, "<form method=\"post\"") {
			t.Errorf("status %d, body %s", response.StatusCode, body)
		}
		if response, _ := visit(t, s.Client(), http.MethodPost, s.URL+"/dashboard/queues/mail/pause", "operator", operator, url.Values{}); response.StatusCode != http.StatusForbidden || paused(engine) {
			t.Errorf("pause: %d", response.StatusCode)
		}
	})
	t.Run("read-write", func(t *testing.T) {
		s, engine, logs := startDashboard(t, dashboardReadWrite)
		browser := s.Client()
		browser.Jar, _ = cookiejar.New(nil)
		// Browsers also attach a cached password to other sites' forms.
		if response, _ := visit(t, browser, http.MethodPost, s.URL+"/dashboard/queues/mail/pause", "operator", operator, url.Values{}); response.StatusCode != http.StatusForbidden || paused(engine) {
			t.Errorf("forged pause: %d", response.StatusCode)
		}
		_, body := visit(t, browser, http.MethodGet, s.URL+"/dashboard/queues", "operator", operator, nil)
		token := regexp.MustCompile(`name="token" value="([0-9a-f]+)"`).FindStringSubmatch(body)
		if token == nil {
			t.Fatalf("no form: %s", body)
		}
		visit(t, browser, http.MethodPost, s.URL+"/dashboard/queues/mail/pause", "operator", operator, url.Values{"token": {token[1]}})
		if !paused(engine) {
			t.Error("the queue is not paused")
		}
		if entry := logs.String(); !strings.Contains(entry, `msg="dashboard action accepted" action=pause queue=mail credential=operator`) || strings.Contains(entry, operator) {
			t.Errorf("log: %s", entry)
		}
		_, err := engine.RegisterSchedule(t.Context(), kiq.ScheduleRequest{
			Name: "digest", IntervalSeconds: 3600, Job: kiq.EnqueueRequest{Queue: "mail", Type: "send"},
		})
		if err != nil {
			t.Fatal(err)
		}
		visit(t, browser, http.MethodPost, s.URL+"/dashboard/schedules/digest/run", "admin%3Aone", dashboardToken("admin:one"), url.Values{"token": {token[1]}})
		if entry := logs.String(); !strings.Contains(entry, `action=schedule-run schedule=digest credential=admin:one`) || strings.Contains(entry, dashboardToken("admin:one")) {
			t.Errorf("schedule log: %s", entry)
		}
	})
}

func TestRejectUnknownDashboardMode(t *testing.T) {
	t.Setenv("KIQ_DASHBOARD", "on")
	if err := run([]string{"--backend", "memory"}); err == nil || !strings.Contains(err.Error(), "KIQ_DASHBOARD") {
		t.Errorf("environment: %v", err)
	}
	t.Setenv("KIQ_DASHBOARD", "off")
	if err := run([]string{"--backend", "memory", "--dashboard", "true"}); err == nil || !strings.Contains(err.Error(), "--dashboard") {
		t.Errorf("flag: %v", err)
	}
}
