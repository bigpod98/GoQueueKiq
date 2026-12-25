package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// listServer serves an engine built from config, with a memory backend,
// to an admin client with the given response limit. The engine's clock
// advances a millisecond per reading, so jobs list in enqueue order.
func listServer(t *testing.T, config server.Config, maxResponse int64) (*client.Client, *server.Engine) {
	t.Helper()
	credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(
		`{"credentials": [{"id": "admin", "tokenSha256": %q, "roles": ["admin"]}]}`, server.HashToken(tokens["admin"]))))
	if err != nil {
		t.Fatal(err)
	}
	config.Backend = memory.New()
	var ticks atomic.Int64
	config.Now = func() time.Time {
		return time.Unix(1_800_000_000, 0).Add(time.Duration(ticks.Add(1)) * time.Millisecond)
	}
	engine := server.NewEngine(config)
	httpServer := httptest.NewServer(server.NewHandler(engine, credentials, nil))
	t.Cleanup(httpServer.Close)
	// The 66 MiB pagination case measures response size and can take longer
	// than the default request timeout under the race detector.
	c, err := client.New(httpServer.URL, tokens["admin"], client.Options{
		AllowHTTP: true, MaxResponseBytes: maxResponse, RequestTimeout: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c, engine
}

// enqueueSized enqueues jobs whose args are a JSON string of size bytes,
// directly through the engine to keep large tests fast.
func enqueueSized(t *testing.T, engine *server.Engine, count, size int) []string {
	t.Helper()
	args := json.RawMessage(`"` + strings.Repeat("x", size-2) + `"`)
	var ids []string
	for range count {
		response, err := engine.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "q", Type: "t", Args: args})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, response.Job.ID)
	}
	return ids
}

// listPages pages through pending jobs and returns their IDs and the size
// of each page.
func listPages(t *testing.T, c *client.Client, limit int) ([]string, []int) {
	t.Helper()
	var ids []string
	var sizes []int
	cursor := ""
	for {
		page, err := c.List(context.Background(), client.ListOptions{State: kiq.StatePending, Queue: "q", Limit: limit, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, len(page.Jobs))
		for _, job := range page.Jobs {
			ids = append(ids, job.ID)
		}
		if page.NextCursor == "" {
			return ids, sizes
		}
		cursor = page.NextCursor
		if len(sizes) > 100 {
			t.Fatal("too many pages")
		}
	}
}

// TestListByteBudget checks that list pages end once their jobs reach the
// byte budget, continue through the cursor, and still list a job larger
// than the budget alone.
func TestListByteBudget(t *testing.T) {
	c, engine := listServer(t, server.Config{ListBytes: 64 << 10}, 0)
	want := enqueueSized(t, engine, 10, 20<<10)
	want = append(want, enqueueSized(t, engine, 1, 100<<10)...)
	want = append(want, enqueueSized(t, engine, 2, 20<<10)...)
	got, sizes := listPages(t, c, server.MaxListLimit)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("listed %v, want %v", got, want)
	}
	if fmt.Sprint(sizes) != "[3 3 3 1 1 2]" {
		t.Fatalf("page sizes %v, want [3 3 3 1 1 2]", sizes)
	}
}

// TestListBudgetCountsEncodedAndStoredBytes lists args whose JSON is six
// times their stored size, and args that are mostly whitespace, which JSON
// drops but listing still loads. Either size ends a page, without omitting
// or repeating jobs.
func TestListBudgetCountsEncodedAndStoredBytes(t *testing.T) {
	for name, args := range map[string]string{
		"escaped":    `"` + strings.Repeat("<", 5<<10) + `"`,
		"whitespace": "[" + strings.Repeat(" ", 30<<10) + "]",
	} {
		t.Run(name, func(t *testing.T) {
			c, engine := listServer(t, server.Config{ListBytes: 64 << 10}, 0)
			var want []string
			for range 5 {
				response, err := engine.Enqueue(context.Background(), kiq.EnqueueRequest{Queue: "q", Type: "t", Args: json.RawMessage(args)})
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, response.Job.ID)
			}
			got, sizes := listPages(t, c, server.MaxListLimit)
			if strings.Join(got, ",") != strings.Join(want, ",") || fmt.Sprint(sizes) != "[2 2 1]" {
				t.Fatalf("pages of %v listing %v, want [2 2 1] listing %v", sizes, got, want)
			}
		})
	}
}

// TestListBeyondClientLimit lists jobs whose single full page would exceed
// the client's default 64 MiB response limit. The default byte budget
// splits it into pages the client accepts, and a client whose limit is too
// small for a page fails with ErrResponseTooLarge rather than a JSON error.
func TestListBeyondClientLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("lists 66 MiB of jobs")
	}
	c, engine := listServer(t, server.Config{}, 0)
	want := enqueueSized(t, engine, 66, kiq.DefaultArgsLimit)
	got, sizes := listPages(t, c, server.MaxListLimit)
	if len(got) != len(want) || strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("listed %d jobs, want %d", len(got), len(want))
	}
	if len(sizes) < 5 {
		t.Fatalf("page sizes %v: 66 MiB of jobs fit fewer than five 16 MiB pages", sizes)
	}

	small, smallEngine := listServer(t, server.Config{}, 1<<20)
	enqueueSized(t, smallEngine, 2, 600<<10)
	_, err := small.List(context.Background(), client.ListOptions{State: kiq.StatePending, Queue: "q", Limit: 2})
	if !errors.Is(err, client.ErrResponseTooLarge) {
		t.Fatalf("List with a 1 MiB response limit: %v, want ErrResponseTooLarge", err)
	}
}
