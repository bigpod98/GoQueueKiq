package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func assertTemporary(t *testing.T, err error, want bool) {
	t.Helper()
	if err == nil {
		t.Fatal("expected a request error")
	}
	for _, candidate := range []error{err, fmt.Errorf("wrapped: %w", err)} {
		if got := client.Temporary(candidate); got != want {
			t.Fatalf("Temporary(%v) = %v, want %v", candidate, got, want)
		}
	}
}

func retryClient(t *testing.T, transport transportFunc, limit int64) *client.Client {
	t.Helper()
	c, err := client.New("https://example.invalid", strings.Repeat("t", 32), client.Options{
		HTTPClient: &http.Client{Transport: transport}, MaxResponseBytes: limit,
		RequestTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestTemporaryHTTPStatuses(t *testing.T) {
	for _, status := range []int{301, 307, 400, 401, 403, 404, 408, 409, 413, 422, 429, 499, 500, 502, 503, 504, 599, 600} {
		for _, body := range []string{"json", "malformed", "oversized", "interrupted"} {
			t.Run(fmt.Sprintf("%d/%s", status, body), func(t *testing.T) {
				c := retryClient(t, func(r *http.Request) (*http.Response, error) {
					var reader io.ReadCloser = io.NopCloser(strings.NewReader(`{"error":"test"}`))
					switch body {
					case "malformed":
						reader = io.NopCloser(strings.NewReader("not JSON"))
					case "oversized":
						reader = io.NopCloser(strings.NewReader(strings.Repeat("x", 65)))
					case "interrupted":
						reader = errorBody{io.ErrUnexpectedEOF}
					}
					return &http.Response{StatusCode: status, Body: reader}, nil
				}, 64)
				_, err := c.Fetch(context.Background(), kiq.FetchRequest{})
				var apiError *client.Error
				if !errors.As(err, &apiError) || apiError.Status != status {
					t.Fatalf("lost HTTP status: %v", err)
				}
				assertTemporary(t, err, status == 408 || status == 429 || (status >= 500 && status <= 599))
			})
		}
	}
}

func TestSuccessfulResponseProtocolErrorsArePermanent(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		limit      int64
	}{
		{"empty", "", 0},
		{"syntax", "{", 0},
		{"type", `{"job":42}`, 0},
		{"trailing", `{} {}`, 0},
		{"timestamp", `{"deadline":"invalid"}`, 0},
		{"oversized", `{"leaseId":"too long"}`, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := retryClient(t, func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			}, tc.limit)
			_, err := c.Fetch(context.Background(), kiq.FetchRequest{})
			assertTemporary(t, err, false)
			if tc.name == "oversized" && !errors.Is(err, client.ErrResponseTooLarge) {
				t.Fatalf("lost size error: %v", err)
			}
			var syntax *json.SyntaxError
			if tc.name == "syntax" && !errors.As(err, &syntax) {
				t.Fatalf("lost decode error: %v", err)
			}
		})
	}
}

func TestTransportRetryClassification(t *testing.T) {
	for _, failure := range []error{errors.New("connection reset"), io.ErrUnexpectedEOF, context.DeadlineExceeded, context.Canceled} {
		for _, stage := range []string{"send", "body"} {
			t.Run(stage+"/"+failure.Error(), func(t *testing.T) {
				c := retryClient(t, func(r *http.Request) (*http.Response, error) {
					if stage == "send" {
						return nil, failure
					}
					return &http.Response{StatusCode: 200, Body: errorBody{failure}}, nil
				}, 0)
				_, err := c.Fetch(context.Background(), kiq.FetchRequest{})
				if !errors.Is(err, failure) {
					t.Fatalf("lost transport cause: %v", err)
				}
				assertTemporary(t, err, failure != context.Canceled)
			})
		}
	}
}

func TestRequestDeadlineIsTemporary(t *testing.T) {
	c := retryClient(t, func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}, 0)
	_, err := c.Fetch(context.Background(), kiq.FetchRequest{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected request deadline: %v", err)
	}
	assertTemporary(t, err, true)
	assertTemporary(t, context.DeadlineExceeded, true)
}

func TestLocalErrorsArePermanent(t *testing.T) {
	if client.Temporary(nil) {
		t.Fatal("nil is temporary")
	}
	assertTemporary(t, context.Canceled, false)
	assertTemporary(t, errors.New("configuration failure"), false)
	_, err := client.New("invalid", strings.Repeat("t", 32), client.Options{})
	assertTemporary(t, err, false)
	c := retryClient(t, func(r *http.Request) (*http.Response, error) {
		t.Error("invalid args sent an HTTP request")
		return nil, errors.New("unexpected request")
	}, 0)
	_, err = c.Enqueue(context.Background(), kiq.EnqueueRequest{Args: json.RawMessage("invalid")})
	assertTemporary(t, err, false)
	_, err = c.EnqueueJSON(context.Background(), "q", "t", failingMarshaler{}, kiq.EnqueueRequest{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost JSON marshaling error: %v", err)
	}
	assertTemporary(t, err, false)
}

type failingMarshaler struct{}

func (failingMarshaler) MarshalJSON() ([]byte, error) { return nil, context.DeadlineExceeded }
