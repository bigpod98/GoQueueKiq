package backendtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func testCursorBoundaries(t *testing.T, b backend.Backend) {
	enqueue(t, b, newJob("q", t0))
	for _, queue := range []string{"", "q"} {
		for _, cursor := range []string{"9223372036854775807", "2147483647", "100"} {
			list, err := b.List(context.Background(), backend.ListQuery{State: kiq.StatePending, Queue: queue, Cursor: cursor, Limit: 10})
			if err != nil || len(list.Jobs) != 0 || list.NextCursor != "" {
				t.Fatalf("cursor %q: %+v %v", cursor, list, err)
			}
		}
		for _, cursor := range []string{"-1", "garbage", "9223372036854775808", "1.5"} {
			_, err := b.List(context.Background(), backend.ListQuery{State: kiq.StatePending, Queue: queue, Cursor: cursor, Limit: 10})
			if !errors.Is(err, backend.ErrInvalidCursor) {
				t.Fatalf("cursor %q: %v", cursor, err)
			}
		}
	}
}

// testListByteBudget checks that a page ends before the job that would pass
// MaxBytes, that its cursor resumes at exactly that job, and that a job
// larger than the budget is still listed, alone. Sizes leave room for how
// each backend measures metadata.
func testListByteBudget(t *testing.T, b backend.Backend) {
	const kib = 1 << 10
	ctx := context.Background()
	at := t0.Add(-time.Hour)
	add := func(queue string, size int, fill func(job *kiq.Job, text string)) string {
		at = at.Add(time.Millisecond)
		job := newJob(queue, at)
		fill(&job, strings.Repeat("x", size*kib))
		return enqueue(t, b, job).ID
	}
	args := func(job *kiq.Job, text string) { job.Args = json.RawMessage(`"` + text + `"`) }
	// pages lists a queue and returns its IDs and the number on each page.
	pages := func(queue string, limit, maxBytes int) (ids []string, sizes []int) {
		t.Helper()
		query := backend.ListQuery{State: kiq.StatePending, Queue: queue, Limit: limit, MaxBytes: maxBytes}
		for {
			list, err := b.List(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			if len(list.Jobs) == 0 {
				t.Fatalf("empty page of %q at cursor %q", queue, query.Cursor)
			}
			for _, job := range list.Jobs {
				ids = append(ids, job.ID)
			}
			sizes = append(sizes, len(list.Jobs))
			if list.NextCursor == "" {
				return ids, sizes
			}
			query.Cursor = list.NextCursor
		}
	}
	var all []string
	for _, test := range []struct {
		name            string
		sizes           []int
		limit, maxBytes int
		want            []int
	}{
		{"budget", []int{10, 10, 10, 10, 10, 10, 10}, 500, 35 * kib, []int{3, 3, 1}},
		{"limit", []int{10, 10, 10, 10, 10}, 2, 35 * kib, []int{2, 2, 1}},
		{"oversized", []int{100, 10, 10, 100, 10, 100, 100}, 500, 35 * kib, []int{1, 2, 1, 1, 1, 1}},
		{"tiny", []int{1, 1, 1}, 500, 1, []int{1, 1, 1}},
		{"unbounded", []int{100, 100, 100}, 500, 0, []int{3}},
	} {
		var want []string
		for _, size := range test.sizes {
			want = append(want, add(test.name, size, args))
		}
		all = append(all, want...)
		ids, sizes := pages(test.name, test.limit, test.maxBytes)
		if !slices.Equal(ids, want) || !slices.Equal(sizes, test.want) {
			t.Fatalf("%s: pages of %v listing %v, want %v listing %v", test.name, sizes, ids, test.want, want)
		}
	}
	// The same holds across queues, where pages mix every size above.
	if ids, _ := pages("", 500, 35*kib); !slices.Equal(ids, all) {
		t.Fatalf("across queues: listed %v, want %v", ids, all)
	}

	// Metadata counts like args.
	for name, fill := range map[string]func(*kiq.Job, string){
		"requires":     func(job *kiq.Job, text string) { job.Requires = map[string]string{"host": text} },
		"progress":     func(job *kiq.Job, text string) { job.Progress = &kiq.Progress{Message: text} },
		"lastError":    func(job *kiq.Job, text string) { job.LastError = &kiq.JobError{Message: text} },
		"lastDeferral": func(job *kiq.Job, text string) { job.LastDeferral = &kiq.Deferral{Message: text} },
	} {
		var want []string
		for range 4 {
			want = append(want, add(name, 10, fill))
		}
		if ids, sizes := pages(name, 500, 35*kib); !slices.Equal(ids, want) || fmt.Sprint(sizes) != "[3 1]" {
			t.Fatalf("%s: pages of %v listing %v, want [3 1] listing %v", name, sizes, ids, want)
		}
	}
}
