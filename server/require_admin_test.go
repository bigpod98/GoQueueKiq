package server

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
)

// Opening a page without credentials is how a browser learns to ask for them,
// so only rejected credentials are logged, sampled with the API's failures.
func TestRequireAdminLogsRejectedCredentials(t *testing.T) {
	credentials, token := loggingCredentials(t)
	var logs bytes.Buffer
	h := NewHandler(NewEngine(Config{Backend: memory.New()}), credentials, slog.New(slog.NewTextHandler(&logs, nil)))
	mux := http.NewServeMux()
	mux.Handle("/pages/", h.RequireAdmin(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("served without an admin credential") })))
	visit := func(id, password string, want int) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/pages/job-secret?query-secret", nil)
		if id != "" {
			r.SetBasicAuth(id, password)
		}
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, r)
		if response.Code != want || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%q: %d %v", id, response.Code, response.Header())
		}
	}
	visit("", "", http.StatusUnauthorized)
	visit("worker", token, http.StatusForbidden)
	if logs.Len() != 0 {
		t.Fatalf("unexpected log: %s", &logs)
	}
	visit("worker", "password-secret", http.StatusUnauthorized)
	visit("other", token, http.StatusUnauthorized)
	if got := strings.Count(logs.String(), "\n"); got != 1 || !strings.Contains(logs.String(), "route=/pages/") || strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), token) {
		t.Fatalf("log: %s", &logs)
	}
}
