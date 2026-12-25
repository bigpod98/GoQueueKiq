package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

func TestDefaultClientRefusesRedirects(t *testing.T) {
	token := strings.Repeat("t", 32)
	leaseID := strings.Repeat("lease-secret", 4)
	operations := []struct {
		name string
		call func(*Client) error
	}{
		{"get", func(c *Client) error {
			_, err := c.Get(context.Background(), "job")
			return err
		}},
		{"fetch", func(c *Client) error {
			_, err := c.Fetch(context.Background(), kiq.FetchRequest{LeaseSeconds: 60})
			return err
		}},
		{"heartbeat", func(c *Client) error {
			_, err := c.Heartbeat(context.Background(), "job", leaseID, kiq.HeartbeatRequest{LeaseSeconds: 60})
			return err
		}},
		{"complete", func(c *Client) error {
			return c.Complete(context.Background(), "job", leaseID)
		}},
		{"fail", func(c *Client) error {
			_, err := c.Fail(context.Background(), "job", leaseID, kiq.FailRequest{Code: "error"})
			return err
		}},
		{"defer", func(c *Client) error {
			_, err := c.Defer(context.Background(), "job", leaseID, kiq.DeferRequest{Code: "wait"})
			return err
		}},
	}
	for _, status := range []int{301, 302, 303, 307, 308} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			for _, destination := range []string{"same-origin", "other-https-port", "https-to-http", "other-host", "http-relative"} {
				t.Run(destination, func(t *testing.T) {
					var requests, credentials, leases, originals atomic.Int64
					receive := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						requests.Add(1)
						if r.Header.Get("Authorization") != "" {
							credentials.Add(1)
						}
						if strings.Contains(r.URL.Path, leaseID) {
							leases.Add(1)
						}
						w.WriteHeader(http.StatusNoContent)
					})
					var target *httptest.Server
					if destination == "other-https-port" {
						target = httptest.NewTLSServer(receive)
					} else {
						target = httptest.NewServer(receive)
					}
					defer target.Close()
					targetURL := target.URL
					if destination == "other-host" {
						targetURL = strings.Replace(targetURL, "127.0.0.1", "localhost", 1)
					}
					handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if strings.HasPrefix(r.URL.Path, "/redirected/") {
							receive.ServeHTTP(w, r)
							return
						}
						originals.Add(1)
						if r.Header.Get("Authorization") != "Bearer "+token {
							t.Error("original request missing bearer credential")
						}
						location := "/redirected" + r.URL.EscapedPath()
						if destination != "same-origin" && destination != "http-relative" {
							location = targetURL + location
						}
						w.Header().Set("Location", location)
						w.WriteHeader(status)
					})
					var source *httptest.Server
					if destination == "http-relative" {
						source = httptest.NewServer(handler)
					} else {
						source = httptest.NewTLSServer(handler)
					}
					defer source.Close()
					c, err := New(source.URL, token, Options{AllowHTTP: destination == "http-relative"})
					if err != nil {
						t.Fatal(err)
					}
					// Trust the test TLS certificate without replacing the default
					// client's redirect policy or changing global transports.
					c.http.Transport = source.Client().Transport
					for _, operation := range operations {
						t.Run(operation.name, func(t *testing.T) {
							before := originals.Load()
							err := operation.call(c)
							if requests.Load() != 0 || credentials.Load() != 0 || leases.Load() != 0 {
								t.Errorf("destination received %d requests, %d bearer credentials, %d lease URLs",
									requests.Load(), credentials.Load(), leases.Load())
							}
							var apiError *Error
							if !errors.As(err, &apiError) || apiError.Status != status {
								t.Fatalf("got %v, want redirect HTTP error %d", err, status)
							}
							if Temporary(err) {
								t.Error("redirect must not be retried as a temporary failure")
							}
							if strings.Contains(err.Error(), leaseID) {
								t.Error("redirect error exposed lease credential")
							}
							if originals.Load()-before != 1 {
								t.Error("expected exactly one original request")
							}
						})
					}
				})
			}
		})
	}
}

func TestCustomHTTPClientOwnsRedirectPolicy(t *testing.T) {
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/redirected")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	policyError := errors.New("custom redirect policy")
	var redirects int
	httpClient := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		redirects++
		return policyError
	}}
	c, err := New(source.URL, strings.Repeat("t", 32), Options{AllowHTTP: true, HTTPClient: httpClient})
	if err != nil {
		t.Fatal(err)
	}
	if c.http != httpClient {
		t.Fatal("custom HTTP client was replaced")
	}
	_, err = c.Get(context.Background(), "job")
	if !errors.Is(err, policyError) || redirects != 1 {
		t.Fatalf("custom redirect policy: %d calls, %v", redirects, err)
	}
}
