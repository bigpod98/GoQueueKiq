package redisbackend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// migrationGate stops each replica after its first pending batch, and checks
// the indexes immediately before it can publish the current layout.
type migrationGate struct {
	hash, layout string
	once         sync.Once
	pending      chan struct{}
	resume       <-chan struct{}
	check        func(context.Context) error
}

func (h *migrationGate) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *migrationGate) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *migrationGate) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == "set" && len(args) > 2 && args[1] == h.layout && args[2] == layoutVersion {
			if err := h.check(ctx); err != nil {
				return err
			}
		}
		err := next(ctx, cmd)
		if err == nil && cmd.Name() == "evalsha" && len(args) > 5 && args[1] == h.hash && args[5] == "pending" {
			h.once.Do(func() {
				close(h.pending)
				select {
				case <-h.resume:
				case <-ctx.Done():
				}
			})
		}
		return err
	}
}

// Equal scores force rank pagination to depend entirely on IDs. Both
// replicas read the first batch before cancellation shifts the next job
// behind their offsets. In the interrupted case all but that job already
// have indexes, so an additions-based retry falsely concludes it is done.
func TestUpgradeLayoutConcurrentMutations(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupted=%v", interrupted), func(t *testing.T) {
			writer, _, prefix := open(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			const count = 2*reindexChunk + 3
			ids := make([]string, count)
			for i := range ids {
				j := job("q", t0, nil)
				j.ID = fmt.Sprintf("legacy-%04d", i)
				ids[i] = mustEnqueue(t, writer, j).ID
			}
			if err := writer.client.Set(ctx, prefix+"layout", "1", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if interrupted {
				if err := writer.client.ZRem(ctx, prefix+"ready:-:q", ids[reindexChunk]).Err(); err != nil {
					t.Fatal(err)
				}
			} else if err := writer.client.Del(ctx, prefix+"ready:-:q", prefix+"heads:q").Err(); err != nil {
				t.Fatal(err)
			}

			// Validate discoverability before either SET, while layout is still
			// old. Membership in ready plus its current head makes every job
			// reachable by successive claims, which we also exercise below.
			check := func(ctx context.Context) error {
				pending, err := writer.client.ZRange(ctx, prefix+"state:pending", 0, -1).Result()
				if err != nil {
					return err
				}
				ready, err := writer.client.ZRange(ctx, prefix+"ready:-:q", 0, -1).Result()
				if err != nil {
					return err
				}
				if !slices.Equal(pending, ready) {
					return fmt.Errorf("publishing the current layout with pending jobs missing from ready: pending=%d ready=%d", len(pending), len(ready))
				}
				heads, err := writer.client.ZRange(ctx, prefix+"heads:q", 0, -1).Result()
				if err != nil {
					return err
				}
				want := fmt.Sprintf("1%016d:%s:-", t0.UnixMilli(), pending[0])
				if !slices.Equal(heads, []string{want}) {
					return fmt.Errorf("publishing the current layout with heads %v, want %s", heads, want)
				}
				return nil
			}
			resume := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(resume) }) }
			defer release()
			done := make(chan error, 2)
			for range 2 {
				b, _ := reopen(t, prefix)
				if err := b.scripts["reindex"].Load(ctx, b.client).Err(); err != nil {
					t.Fatal(err)
				}
				gate := &migrationGate{hash: b.scripts["reindex"].Hash(), layout: prefix + "layout",
					pending: make(chan struct{}), resume: resume, check: check}
				b.client.(*redis.Client).AddHook(gate)
				go func() {
					queues, err := b.Queues(ctx, t0)
					if err == nil && (len(queues) != 1 || queues[0].Pending != count) {
						err = fmt.Errorf("first queue summary after migration: %+v", queues)
					}
					done <- err
				}()
				select {
				case <-gate.pending:
				case <-ctx.Done():
					t.Fatal("replica did not reach first pending batch")
				}
			}
			if version := writer.client.Get(ctx, prefix+"layout").Val(); version != "1" {
				t.Fatalf("layout published before migration completed: %q", version)
			}
			if _, err := writer.Cancel(ctx, ids[0], t0); err != nil {
				t.Fatal(err)
			}
			// New writes on either side of the batch's ID boundary must keep
			// their own indexes even if a scan never visits them.
			for _, id := range []string{"a-inserted", "z-inserted"} {
				j := job("q", t0, nil)
				j.ID = id
				mustEnqueue(t, writer, j)
			}
			// Removing an additional early job offsets the early insertion,
			// leaving the legacy boundary job behind a rank-based cursor.
			if _, err := writer.Cancel(ctx, ids[1], t0); err != nil {
				t.Fatal(err)
			}
			release()
			for range 2 {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if version := writer.client.Get(ctx, prefix+"layout").Val(); version != layoutVersion {
				t.Fatalf("layout %q, want %q", version, layoutVersion)
			}
			reader, _ := reopen(t, prefix)
			want := append([]string{"a-inserted"}, ids[2:]...)
			want = append(want, "z-inserted")
			for _, id := range want {
				got, ok := claimWith(t, reader, nil, "q")
				if !ok || got.ID != id {
					t.Fatalf("claimed %q %v, want surviving pending job %s", got.ID, ok, id)
				}
			}
			if _, ok := claimWith(t, reader, nil, "q"); ok {
				t.Fatal("claimed a cancelled or duplicate job")
			}
		})
	}
}

func TestUpgradeLayoutResumesAfterInterruption(t *testing.T) {
	writer, _, prefix := open(t)
	ctx := context.Background()
	for range reindexChunk + 1 {
		mustEnqueue(t, writer, job("q", t0, nil))
	}
	if err := writer.client.Set(ctx, prefix+"layout", "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := writer.client.Del(ctx, prefix+"ready:-:q", prefix+"heads:q").Err(); err != nil {
		t.Fatal(err)
	}
	b, _ := reopen(t, prefix)
	if err := b.scripts["reindex"].Load(ctx, b.client).Err(); err != nil {
		t.Fatal(err)
	}
	interrupted, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	gate := &migrationGate{hash: b.scripts["reindex"].Hash(), pending: make(chan struct{})}
	b.client.(*redis.Client).AddHook(gate)
	done := make(chan error, 1)
	go func() {
		_, err := b.Queues(interrupted, t0)
		done <- err
	}()
	select {
	case <-gate.pending:
	case <-interrupted.Done():
		t.Fatal("migration did not reach first pending batch")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted migration: %v", err)
	}
	if b.layoutReady.Load() {
		t.Fatal("interrupted migration marked the process ready")
	}
	if version := writer.client.Get(ctx, prefix+"layout").Val(); version != "1" {
		t.Fatalf("interrupted migration published layout %q", version)
	}
	// A fresh replica starts from cursor zero and can reuse all partial work.
	reader, _ := reopen(t, prefix)
	queues, err := reader.Queues(ctx, t0)
	if err != nil || len(queues) != 1 || queues[0].Pending != reindexChunk+1 {
		t.Fatalf("queue summary after interruption: %+v, %v", queues, err)
	}
	for range reindexChunk + 1 {
		if _, ok := claimWith(t, reader, nil, "q"); !ok {
			t.Fatal("surviving job was lost after migration resumed")
		}
	}
	if _, ok := claimWith(t, reader, nil, "q"); ok {
		t.Fatal("claimed a duplicate after migration resumed")
	}
}

func TestFirstQueueSummaryAfterLegacyQuarantine(t *testing.T) {
	for _, path := range []string{"/v1/queues", "/metrics"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			writer, _, prefix := open(t)
			stale := mustEnqueue(t, writer, job("q", t0.Add(-time.Hour), nil))
			// Layout 3 quarantine detached the global index but could leave
			// the queue entry behind. Its stale score also inflated latency.
			pipe := writer.client.Pipeline()
			pipe.ZRem(ctx, prefix+"state:pending", stale.ID)
			pipe.HSet(ctx, prefix+"quarantine", stale.ID, "damaged")
			pipe.Del(ctx, prefix+"indexmeta:"+stale.ID)
			pipe.Set(ctx, prefix+"layout", "3", 0)
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			reader, _ := reopen(t, prefix)
			engine := server.NewEngine(server.Config{Backend: reader, Now: func() time.Time { return t0 }})
			token := kiq.NewToken()
			credentials, err := server.ParseCredentials([]byte(fmt.Sprintf(
				`{"credentials":[{"id":"test","roles":["admin"],"tokenSha256":%q}]}`, server.HashToken(token))))
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Header.Set("Authorization", "Bearer "+token)
			response := httptest.NewRecorder()
			server.NewHandler(engine, credentials, nil).ServeHTTP(response, request)
			if response.Code != http.StatusOK {
				t.Fatalf("%s returned %d: %s", path, response.Code, response.Body)
			}
			if path == "/metrics" {
				for _, metric := range []string{"kiq_queue_pending", "kiq_queue_latency_seconds"} {
					if !strings.Contains(response.Body.String(), metric+"{queue=\"q\"} 0\n") {
						t.Fatalf("expected %s to be 0 in first scrape: %s", metric, response.Body)
					}
				}
			} else {
				var summary kiq.QueuesResponse
				if err := json.NewDecoder(response.Body).Decode(&summary); err != nil {
					t.Fatal(err)
				}
				if len(summary.Queues) != 1 || summary.Queues[0] != (kiq.QueueStats{Name: "q"}) {
					t.Fatalf("first queue summary: %+v", summary.Queues)
				}
			}
			if got := writer.client.Get(ctx, prefix+"layout").Val(); got != layoutVersion {
				t.Fatalf("first %s left layout %q", path, got)
			}
		})
	}
}

func TestUnsupportedLayoutLeavesStorageUnchanged(t *testing.T) {
	for _, version := range []string{"5", "0", "broken", ""} {
		t.Run(fmt.Sprintf("marker=%q", version), func(t *testing.T) {
			writer, _, prefix := open(t)
			ctx := context.Background()
			stored := mustEnqueue(t, writer, job("q", t0, nil))
			pipe := writer.client.Pipeline()
			pipe.Set(ctx, prefix+"layout", version, 0)
			pipe.Del(ctx, prefix+"indexmeta:"+stored.ID, prefix+"heads:q")
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			snapshot := func() map[string]string {
				keys, err := writer.client.Keys(ctx, prefix+"*").Result()
				if err != nil {
					t.Fatal(err)
				}
				values := make(map[string]string, len(keys))
				for _, key := range keys {
					values[key], err = writer.client.Dump(ctx, key).Result()
					if err != nil {
						t.Fatal(err)
					}
				}
				return values
			}
			before := snapshot()
			reader, _ := reopen(t, prefix)
			_, readErr := reader.Queues(ctx, t0)
			_, jobErr := reader.Get(ctx, stored.ID)
			_, statsErr := reader.Stats(ctx)
			_, writeErr := reader.Cancel(ctx, stored.ID, t0)
			for _, err := range []error{readErr, jobErr, statsErr, writeErr} {
				if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("unsupported Redis layout %q", version)) {
					t.Fatalf("layout %q: got %v", version, err)
				}
			}
			if !maps.Equal(before, snapshot()) {
				t.Fatal("rejecting an unsupported layout changed stored data")
			}
			if reader.layoutReady.Load() {
				t.Fatal("rejecting an unsupported layout marked the process ready")
			}
		})
	}
}

// No later claim can find a stale pending entry in a layout without heads.
// A tick cannot identify a missing job's queue without layout 4 provenance.
// Both migration scans must clean the entries they reach, including when
// the corresponding entry in the other index has already gone.
func TestMigrationCleansStaleStateIndexes(t *testing.T) {
	for _, layout := range []string{"unversioned", "1", "2", "3"} {
		t.Run(layout, func(t *testing.T) {
			ctx := t.Context()
			writer, _, prefix := open(t)
			early := t0.Add(-time.Hour)
			cancelled := mustEnqueue(t, writer, job("q", early, nil))
			moveTo(t, writer, cancelled, kiq.StateCancelled)
			healthy := mustEnqueue(t, writer, job("q", t0, nil))
			pipe := writer.client.Pipeline()
			pipe.Del(ctx, prefix+"indexmeta:"+cancelled.ID, prefix+"indexmeta:"+healthy.ID)
			pipe.Del(ctx, prefix+"layout")
			if layout != "unversioned" {
				pipe.Set(ctx, prefix+"layout", layout, 0)
			}
			if layout == "1" || layout == "unversioned" {
				pipe.Del(ctx, prefix+"heads:q", prefix+"ready:-:q", prefix+"qstate:cancelled:q")
			}
			for _, state := range kiq.States {
				global := prefix + "state:" + string(state)
				queue := writer.queueIndex(state, "q")
				if state != kiq.StateCancelled {
					entry := redis.Z{Score: float64(early.UnixMilli()), Member: cancelled.ID}
					pipe.ZAdd(ctx, global, entry)
					pipe.ZAdd(ctx, queue, entry)
				}
				for i, indexes := range [][]string{{global, queue}, {global}, {queue}} {
					id := fmt.Sprintf("missing-%s-%d", state, i)
					for _, index := range indexes {
						pipe.ZAdd(ctx, index, redis.Z{Score: float64(early.UnixMilli()), Member: id})
					}
				}
			}
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
			reader, _ := reopen(t, prefix)
			queues, err := reader.Queues(ctx, t0)
			if err != nil || len(queues) != 1 || queues[0] != (kiq.QueueStats{Name: "q", Pending: 1}) {
				t.Errorf("first queue summary: %+v %v", queues, err)
			}
			for _, state := range kiq.States {
				var want []string
				switch state {
				case kiq.StatePending:
					want = []string{healthy.ID}
				case kiq.StateCancelled:
					want = []string{cancelled.ID}
				}
				for _, index := range []string{prefix + "state:" + string(state), reader.queueIndex(state, "q")} {
					got, err := reader.client.ZRange(ctx, index, 0, -1).Result()
					if err != nil || !slices.Equal(got, want) {
						t.Errorf("%s after migration: %v %v, want %v", index, got, err, want)
					}
				}
			}
			if got, ok := claimWith(t, reader, nil, "q"); !ok || got.ID != healthy.ID {
				t.Fatalf("claim after migration: %q %v, want %q", got.ID, ok, healthy.ID)
			}
		})
	}
}

// Hold the first layout read in flight without a live Redis server.
type blockedLayoutReader struct {
	redis.UniversalClient
	started chan struct{}
	release chan struct{}
}

func (r blockedLayoutReader) Get(ctx context.Context, key string) *redis.StringCmd {
	close(r.started)
	<-r.release
	return redis.NewStringResult(layoutVersion, nil)
}

func TestLayoutWaitRespectsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := blockedLayoutReader{started: make(chan struct{}), release: make(chan struct{})}
		b := New(r, Options{})
		done := make(chan error, 1)
		go func() { done <- b.ensureLayout(t.Context()) }()
		<-r.started
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		// A delayed release bounds the test even if a waiter ignores its deadline.
		release := time.AfterFunc(time.Minute, func() { close(r.release) })
		err := b.ensureLayout(ctx)
		if !release.Stop() {
			t.Fatal("waiter blocked until another request finished migration")
		}
		close(r.release)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting for migration: %v", err)
		}
		if err := <-done; err != nil || !b.layoutReady.Load() {
			t.Fatalf("waiter interrupted migration: %v", err)
		}
	})
}
