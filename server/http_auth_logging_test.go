package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
)

func TestAuthenticationFailureLogRedaction(t *testing.T) {
	credentials, token := loggingCredentials(t)
	for _, test := range []struct{ name, peer, want string }{
		{"ipv4", "192.0.2.17:12345", "192.0.2.17"},
		{"ipv6", "[2001:db8::17]:12345", "2001:db8::17"},
		{"mapped ipv4", "[::ffff:192.0.2.17]:12345", "192.0.2.17"},
		{"malformed", "https://peer-secret@example.com/", "unknown"},
		{"oversized", strings.Repeat("peer-secret", 1000), "unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			h := NewHandler(NewEngine(Config{Backend: memory.New()}), credentials, logger)
			r := httptest.NewRequest(http.MethodPost, "https://user-secret:password-secret@example.com/v1/jobs/job-secret/leases/lease-secret/complete?token=query-secret", strings.NewReader("body-secret"))
			r.RemoteAddr = test.peer
			r.Header.Set("Authorization", "Bearer "+token+"-invalid-token-secret")
			r.Header.Set("Forwarded", "for=forwarded-secret")
			r.Header.Set("X-Forwarded-For", "forwarded-secret")
			r.Header.Set("X-Real-IP", "real-ip-secret")
			response := httptest.NewRecorder()
			h.ServeHTTP(response, r)
			if response.Code != http.StatusUnauthorized || response.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("response = %d %s", response.Code, response.Body)
			}
			for _, secret := range []string{token, "secret", "Authorization", "Bearer", "https://"} {
				if strings.Contains(logs.String(), secret) {
					t.Fatalf("log contains %q: %s", secret, &logs)
				}
			}
			var entry map[string]any
			if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
				t.Fatal(err)
			}
			if entry["msg"] != "authentication failed" || entry["level"] != "WARN" || entry["peer"] != test.want || entry["route"] != "POST /v1/jobs/{id}/leases/{lease}/complete" {
				t.Fatalf("log = %v", entry)
			}
		})
	}
}

func TestAuthenticationFailureLogVolume(t *testing.T) {
	credentials, _ := loggingCredentials(t)
	var logs bytes.Buffer
	h := NewHandler(NewEngine(Config{Backend: memory.New()}), credentials, slog.New(slog.NewJSONHandler(&logs, nil)))
	var wg sync.WaitGroup
	for i := range 256 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			path := "/v1/jobs"
			if i%2 == 0 {
				path = "/metrics"
			}
			r := httptest.NewRequest(http.MethodGet, path, nil)
			r.RemoteAddr = fmt.Sprintf("192.0.2.%d:12345", i)
			r.Header.Set("Authorization", fmt.Sprintf("Bearer invalid-%032d", i))
			response := httptest.NewRecorder()
			h.ServeHTTP(response, r)
			if response.Code != http.StatusUnauthorized {
				t.Errorf("response = %d", response.Code)
			}
		}()
	}
	wg.Wait()
	if got := bytes.Count(logs.Bytes(), []byte("\n")); got != 1 {
		t.Fatalf("logged %d entries for a burst across peers and routes", got)
	}
	// Advance the sampling window without sleeping for a minute. The next
	// failure must become visible even after the previous burst was suppressed.
	h.authLogMu.Lock()
	h.authLogNext = time.Now().Add(-authLogInterval)
	h.authLogMu.Unlock()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if got := bytes.Count(logs.Bytes(), []byte("\n")); got != 2 {
		t.Fatalf("logged %d entries after a new window, want 2", got)
	}
}

type blockedAuthLogWriter struct {
	started chan struct{}
	release chan struct{}
}

func (w blockedAuthLogWriter) Write(p []byte) (int, error) {
	close(w.started)
	<-w.release
	return len(p), nil
}

func TestAuthenticationFailureBusyLogger(t *testing.T) {
	credentials, _ := loggingCredentials(t)
	writer := blockedAuthLogWriter{make(chan struct{}), make(chan struct{})}
	h := NewHandler(NewEngine(Config{Backend: memory.New()}), credentials, slog.New(slog.NewTextHandler(writer, nil)))
	firstDone := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/metrics", nil))
		close(firstDone)
	}()
	defer func() {
		close(writer.release)
		select {
		case <-firstDone:
		case <-time.After(5 * time.Second):
			t.Error("first request did not finish after releasing log writer")
		}
	}()
	select {
	case <-writer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first request did not reach log writer")
	}
	done := make(chan int, 1)
	go func() {
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		done <- response.Code
	}()
	select {
	case status := <-done:
		if status != http.StatusUnauthorized {
			t.Fatalf("response = %d", status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a busy logger blocked another rejected request")
	}
}

func TestAuthenticationLogIgnoresOtherResponses(t *testing.T) {
	credentials, token := loggingCredentials(t)
	var logs bytes.Buffer
	h := NewHandler(NewEngine(Config{Backend: memory.New()}), credentials, slog.New(slog.NewJSONHandler(&logs, nil)))
	for _, test := range []struct {
		path   string
		token  string
		status int
	}{
		{"/v1/jobs", token, http.StatusForbidden}, // worker role cannot list jobs
		{"/healthz", "", http.StatusNoContent},
		{"/does-not-exist", "", http.StatusNotFound},
	} {
		r := httptest.NewRequest(http.MethodGet, test.path, nil)
		if test.token != "" {
			r.Header.Set("Authorization", "Bearer "+test.token)
		}
		response := httptest.NewRecorder()
		h.ServeHTTP(response, r)
		if response.Code != test.status {
			t.Fatalf("%s: response = %d, want %d", test.path, response.Code, test.status)
		}
	}
	if logs.Len() != 0 {
		t.Fatalf("unexpected authentication warning: %s", &logs)
	}
}
