package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCompleteRequires204(t *testing.T) {
	for _, status := range []int{200, 201, 202, 204, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
			defer s.Close()
			c, err := New(s.URL, strings.Repeat("x", 32), Options{AllowHTTP: true})
			if err != nil {
				t.Fatal(err)
			}
			err = c.Complete(context.Background(), "job", "lease")
			if (err == nil) != (status == 204) {
				t.Fatalf("status %d: %v", status, err)
			}
		})
	}
}
