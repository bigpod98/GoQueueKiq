package client_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestNewRejectsMalformedBearerTokens(t *testing.T) {
	const token = "opaque-token-for-construction-tests"
	options := client.Options{HTTPClient: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
		t.Error("client construction sent an HTTP request")
		return nil, errors.New("unexpected request")
	})}}
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"leading space", " " + token},
		{"trailing space", token + " "},
		{"internal space", token + " suffix"},
		{"tab", token + "\tsuffix"},
		{"carriage return", token + "\rsuffix"},
		{"line feed", token + "\nsuffix"},
		{"NUL", token + "\x00suffix"},
		{"other control", token + "\x1fsuffix"},
		{"DEL", token + "\x7fsuffix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := client.New("https://example.invalid", tc.token, options)
			if c != nil {
				t.Errorf("constructor returned a client for a malformed token")
			}
			assertTemporary(t, err, false)
			if strings.Contains(err.Error(), token) {
				t.Error("constructor error exposed token contents")
			}
		})
	}
}

func TestEnqueueRejectsMalformedUniqueKeyBeforeEncoding(t *testing.T) {
	c, err := client.New("https://example.invalid", kiq.NewToken(), client.Options{
		HTTPClient: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			t.Error("malformed key sent to server")
			return nil, errors.New("unexpected request")
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Enqueue(t.Context(), kiq.EnqueueRequest{Queue: "q", Type: "t", UniqueKey: "bad\xff"})
	assertTemporary(t, err, false)
}

func TestNewAcceptsBearerTokens(t *testing.T) {
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"generated", kiq.NewToken()},
		{"32-byte opaque token", strings.Repeat("aB+-._~=", 4)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+tc.token {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer s.Close()
			c, err := client.New(s.URL, tc.token, client.Options{AllowHTTP: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Fetch(context.Background(), kiq.FetchRequest{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestResponseLimit checks that a successful response up to
// MaxResponseBytes decodes and a longer one fails with ErrResponseTooLarge
// instead of a truncated-JSON error.
func TestResponseLimit(t *testing.T) {
	body := `{"jobs":[{"id":"` + strings.Repeat("a", 32) + `","queue":"q","type":"t","state":"pending","args":"` + strings.Repeat("a", 1000) + `"}]}`
	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	list := func(limit int64) (kiq.JobList, error) {
		c, err := client.New(server.URL, strings.Repeat("t", 32), client.Options{AllowHTTP: true, MaxResponseBytes: limit})
		if err != nil {
			t.Fatal(err)
		}
		return c.List(context.Background(), client.ListOptions{State: kiq.StatePending})
	}

	page, err := list(int64(len(body)))
	if err != nil || len(page.Jobs) != 1 || len(page.Jobs[0].Args) != 1002 {
		t.Fatalf("response at the limit: %d jobs, %v", len(page.Jobs), err)
	}
	if _, err := list(0); err != nil {
		t.Fatalf("default limit: %v", err)
	}
	_, err = list(int64(len(body)) - 1)
	if !errors.Is(err, client.ErrResponseTooLarge) {
		t.Fatalf("response over the limit: %v, want ErrResponseTooLarge", err)
	}

	// An error response keeps its status even when its body is cut short.
	status = http.StatusServiceUnavailable
	_, err = list(10)
	var apiError *client.Error
	if !errors.As(err, &apiError) || apiError.Status != http.StatusServiceUnavailable || !client.Temporary(err) {
		t.Fatalf("oversized error response: %v", err)
	}
}
