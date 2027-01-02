// Package redisbackend stores jobs in Redis or a compatible server such as
// Valkey. Each state transition is one Lua script, so concurrent kiqd
// replicas sharing a server stay consistent. Run Redis with persistence
// (AOF with fsync every second, or stricter) so acknowledged jobs survive a
// restart, and without eviction (maxmemory-policy noeviction).
// docs/design.md describes the key layout and topology support.
package redisbackend

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// DefaultPrefix is a hash tag, so every key maps to one Redis Cluster slot.
const DefaultPrefix = "{kiq}:"

// claimBudget bounds how many requirement-set heads one claim script
// inspects; a claim needing more continues in further script calls. It is a
// variable so tests can lower it.
var claimBudget = 200

// Retry one changed payload before deferring unstable data to a later poll or tick.
const maxPayloadChecks = 2

// layoutVersion marks storage whose queue and requirement indexes are
// complete. Layout 2 added queue/requirement indexes; layout 3 fixes signed
// timestamp ordering in heads. Layout 4 adds independent index provenance.
// The first operation that accesses stored data upgrades existing indexes.
const (
	layoutVersion = "4"
	reindexChunk  = 500
)

// Options configures a backend.
type Options struct {
	// Prefix namespaces every key; empty uses DefaultPrefix. Separate
	// deployments sharing one server need distinct prefixes.
	Prefix string
}

// Backend stores jobs in Redis.
type Backend struct {
	client  redis.UniversalClient
	prefix  string
	route   []string
	scripts map[string]*redis.Script

	layoutLock  chan struct{}
	layoutReady atomic.Bool
}

var _ backend.Backend = (*Backend)(nil)

// New wraps a client without changing its configuration. Close closes it.
// Callers should enable go-redis ContextTimeoutEnabled so socket reads and
// writes respect context deadlines, and configure finite transport timeouts.
// Cancelling a context does not necessarily interrupt an already-blocked read;
// use deadlines to bound operations.
func New(client redis.UniversalClient, options Options) *Backend {
	prefix := cmp.Or(options.Prefix, DefaultPrefix)
	b := &Backend{
		client: client, prefix: prefix, route: []string{prefix + "queues"},
		scripts: map[string]*redis.Script{}, layoutLock: make(chan struct{}, 1),
	}
	for name, body := range map[string]string{
		"enqueue": enqueueScript, "claim": claimScript, "heartbeat": heartbeatScript, "complete": completeScript,
		"fail": failScript, "defer": deferScript, "cancel": cancelScript, "retry": retryScript, "lookup": lookupScript,
		"delete": deleteScript, "tick": tickScript,
		"schedule": scheduleScript, "changeSchedule": changeScheduleScript,
		"workers": workersScript, "recordWorker": recordWorkerScript,
		"reindex": reindexScript, "provenance": provenanceScript,
		"pause": pauseScript, "resume": resumeScript, "queue": queueScript,
		"queues": queuesScript, "stats": statsScript, "list": listScript,
	} {
		b.scripts[name] = redis.NewScript(prelude + body)
	}
	return b
}

// Open connects to the single Redis endpoint at a redis:// or rediss://
// URL. For Sentinel or Cluster, pass a go-redis failover or cluster client
// to New; the key layout keeps every key in the prefix's hash slot.
func Open(rawURL string, options Options) (*Backend, error) {
	parsed, err := redis.ParseURL(rawURL)
	if err != nil {
		// Parser errors can contain credentials anywhere in the URL, including
		// option names and values. Do not retain them even through wrapping.
		return nil, errors.New("redis URL: invalid URL or options; check scheme, host, port, database, and query options")
	}
	parsed.ContextTimeoutEnabled = true
	return New(redis.NewClient(parsed), options), nil
}

func (b *Backend) run(ctx context.Context, script string, args ...any) (any, error) {
	// Every normal script must wait for migration before it can initialize
	// provenance or remove the legacy membership that migration depends on.
	// Only the migration's own scripts bypass this guard. Once ready, this
	// costs one atomic load and does no Redis reads or scans.
	if script != "provenance" && script != "reindex" {
		if err := b.ensureLayout(ctx); err != nil {
			return nil, err
		}
	}
	result, err := b.scripts[script].Run(ctx, b.client, b.route, append([]any{b.prefix}, args...)...).Result()
	if err == nil || errors.Is(err, redis.Nil) {
		return result, nil
	}
	if code, ok := strings.CutPrefix(err.Error(), "KIQ "); ok {
		switch code {
		case "operation_expired":
			return nil, backend.ErrOperationExpired
		case "not_found":
			return nil, backend.ErrNotFound
		case "lease_lost":
			return nil, backend.ErrLeaseLost
		case "cancellation_requested":
			return nil, backend.ErrCancellationRequested
		case "not_terminal":
			return nil, backend.ErrNotTerminal
		case "not_retryable":
			return nil, backend.ErrNotRetryable
		case "schedule_changed":
			return nil, backend.ErrScheduleChanged
		case "schedule_busy":
			return nil, backend.ErrScheduleBusy
		case "unique_conflict":
			return nil, backend.ErrUniqueConflict
		}
	}
	return nil, fmt.Errorf("redis %s: %w", script, err)
}

func (b *Backend) runJob(ctx context.Context, script string, args ...any) (kiq.Job, error) {
	reply, err := b.run(ctx, script, args...)
	if err != nil {
		return kiq.Job{}, err
	}
	return decodeReply(reply)
}

func (b *Backend) Enqueue(ctx context.Context, job kiq.Job) (kiq.Job, bool, error) {
	args := append([]any{job.ID, job.UniqueKey, string(job.State), job.Queue, ms(job.RunAt), ms(job.CreatedAt)}, encodeJob(job)...)
	reply, err := b.run(ctx, "enqueue", args...)
	if err != nil {
		return kiq.Job{}, false, err
	}
	pair, ok := reply.([]any)
	if !ok || len(pair) != 2 {
		return kiq.Job{}, false, fmt.Errorf("unexpected enqueue reply %T", reply)
	}
	stored, err := decodeReply(pair[1])
	return stored, pair[0] == int64(1), err
}

// ensureLayout rebuilds indexes that an earlier layout lacked, once per
// process. Every step is idempotent, so replicas may run it concurrently;
// scan cursors visit every surviving legacy job despite concurrent removals.
// New writes and state transitions already maintain the complete indexes.
func (b *Backend) ensureLayout(ctx context.Context) error {
	if b.layoutReady.Load() {
		return nil
	}
	// A migration can span many Redis calls. Waiters must be able to
	// abandon their own requests without interrupting the migrator.
	select {
	case b.layoutLock <- struct{}{}:
		defer func() { <-b.layoutLock }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.layoutReady.Load() {
		return nil
	}
	key := b.prefix + "layout"
	version, err := b.client.Get(ctx, key).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if version != layoutVersion {
		// An absent marker predates versioned layouts. A present marker,
		// including an empty string, must identify a known legacy format.
		if err == nil && version != "1" && version != "2" && version != "3" {
			return fmt.Errorf("unsupported Redis layout %q (current version %s)", version, layoutVersion)
		}
		// Queue membership is the source of legacy provenance, even when
		// job.queue was damaged. SSCAN/ZSCAN keep each migration call small.
		var queueCursor uint64
		for {
			queues, next, err := b.client.SScan(ctx, b.prefix+"queues", queueCursor, "", reindexChunk).Result()
			if err != nil {
				return err
			}
			for _, queue := range queues {
				for _, state := range kiq.States {
					if err := b.migrateIndex(ctx, "provenance", state, queue, b.queueIndex(state, queue)); err != nil {
						return err
					}
				}
			}
			queueCursor = next
			if queueCursor == 0 {
				break
			}
		}
		for _, state := range kiq.States {
			if err := b.migrateIndex(ctx, "reindex", state, "", b.prefix+"state:"+string(state)); err != nil {
				return err
			}
		}
		if err := b.client.Set(ctx, key, layoutVersion, 0).Err(); err != nil {
			return err
		}
	}
	b.layoutReady.Store(true)
	return nil
}

// COUNT is a hint, and compact indexes can return every member at once.
// Consume the entire page in bounded slices before advancing its scan cursor.
func (b *Backend) migrateIndex(ctx context.Context, script string, state kiq.State, queue, key string) error {
	var cursor uint64
	for {
		page, next, err := b.client.ZScan(ctx, key, cursor, "", reindexChunk).Result()
		if err != nil {
			return err
		}
		for len(page) > 0 {
			batch := min(reindexChunk, len(page)/2)
			args := make([]any, 2, batch+2)
			args[0], args[1] = string(state), queue
			for i := range batch {
				args = append(args, page[2*i])
			}
			reply, err := b.run(ctx, script, args...)
			if err != nil {
				return err
			}
			consumed, ok := reply.(int64)
			if !ok || consumed < 1 || consumed > int64(batch) {
				return fmt.Errorf("unexpected %s result %v", script, reply)
			}
			page = page[2*consumed:]
		}
		cursor = next
		if cursor == 0 {
			return nil
		}
	}
}

// Claim runs the claim script until it claims a job or has inspected every
// requirement set of every listed queue. Each call inspects at most
// claimBudget sets, so no single script blocks Redis for long however many
// incompatible jobs wait ahead of an eligible one.
func (b *Backend) Claim(ctx context.Context, claim backend.Claim) (kiq.Job, bool, error) {
	if err := b.ensureLayout(ctx); err != nil {
		return kiq.Job{}, false, err
	}
	labels, err := json.Marshal(claim.Labels)
	if err != nil {
		return kiq.Job{}, false, err
	}
	if len(claim.Labels) == 0 {
		// cjson decodes an empty object as an empty table, but not null.
		labels = []byte("{}")
	}
	first, after := int64(1), ""
	var checkingMember string
	var checks int
	digest, valid := "", false
	// The call number tells a repeated call, sent again after a lost reply,
	// from a later one that reaches the same cursor after a rewind.
	for call := 1; ; call++ {
		args := []any{ms(claim.Now), ms(claim.Deadline), claim.LeaseID, claim.WorkerID, claim.Instance, string(labels),
			claimBudget, first, after, call}
		for _, queue := range claim.Queues {
			args = append(args, queue)
		}
		args = append(args, digest, valid)
		reply, err := b.run(ctx, "claim", args...)
		if err != nil || reply == nil {
			return kiq.Job{}, false, err
		}
		values, ok := reply.([]any)
		if ok && len(values) == 2 && values[0] == int64(1) {
			job, err := decodeReply(values[1])
			return job, err == nil, err
		}
		if !ok || (len(values) != 3 && len(values) != 5) || values[0] != int64(0) {
			return kiq.Job{}, false, fmt.Errorf("unexpected claim reply %T", reply)
		}
		first, _ = values[1].(int64)
		after, _ = values[2].(string)
		// A newly promoted head can exhaust the script's budget before it
		// reaches the checked job. Keep the verdict across suspensions:
		// the script rechecks the digest before using it.
		if len(values) == 5 {
			member := values[4].(string)
			if checkingMember != member {
				checkingMember, checks = member, 0
			}
			if checks == maxPayloadChecks {
				after = member
				digest, valid = "", false
				continue
			}
			checks++
			digest, valid = checkLargeArgs(values[3].(string))
		}
	}
}

func (b *Backend) Heartbeat(ctx context.Context, lease backend.LeaseRef, now, deadline time.Time, progress *kiq.Progress) (kiq.HeartbeatResponse, error) {
	reply, err := b.run(ctx, "heartbeat", lease.JobID, lease.LeaseID, lease.WorkerID, ms(now), ms(deadline), encodeProgress(progress))
	if err != nil {
		return kiq.HeartbeatResponse{}, err
	}
	values, ok := reply.([]any)
	if !ok || len(values) != 3 {
		return kiq.HeartbeatResponse{}, fmt.Errorf("unexpected heartbeat reply %T", reply)
	}
	raw, _ := values[0].(string)
	effective, err := parseMS(raw)
	if err != nil {
		return kiq.HeartbeatResponse{}, err
	}
	return kiq.HeartbeatResponse{Deadline: effective, Cancel: values[1] == "1", Stale: values[2] == int64(1)}, nil
}

func (b *Backend) Complete(ctx context.Context, lease backend.LeaseRef, now time.Time) error {
	_, err := b.run(ctx, "complete", lease.JobID, lease.LeaseID, lease.WorkerID, ms(now))
	return err
}

func (b *Backend) Fail(ctx context.Context, lease backend.LeaseRef, failure backend.Failure) (kiq.State, error) {
	reply, err := b.run(ctx, "fail", lease.JobID, lease.LeaseID, lease.WorkerID, ms(failure.Now),
		encodeError(failure.Error), msPointer(failure.RetryAt))
	if err != nil {
		return "", err
	}
	state, _ := reply.(string)
	return kiq.State(state), nil
}

func (b *Backend) Defer(ctx context.Context, lease backend.LeaseRef, deferral backend.Deferral) (kiq.State, error) {
	reply, err := b.run(ctx, "defer", lease.JobID, lease.LeaseID, lease.WorkerID, ms(deferral.Now),
		encodeDeferral(&deferral.Reason), encodeError(deferral.Error), ms(deferral.RunAt))
	if err != nil {
		return "", err
	}
	state, _ := reply.(string)
	return kiq.State(state), nil
}

func (b *Backend) Cancel(ctx context.Context, id string, now time.Time) (kiq.Job, error) {
	return b.runJob(ctx, "cancel", id, ms(now))
}

func (b *Backend) Retry(ctx context.Context, id string, now time.Time) (kiq.Job, error) {
	return b.runJob(ctx, "retry", id, ms(now))
}

func (b *Backend) Delete(ctx context.Context, id string) error {
	_, err := b.run(ctx, "delete", id)
	return err
}

func (b *Backend) Get(ctx context.Context, id string) (kiq.Job, error) {
	if err := b.ensureLayout(ctx); err != nil {
		return kiq.Job{}, err
	}
	fields, err := b.client.HGetAll(ctx, b.prefix+"job:"+id).Result()
	if err != nil {
		return kiq.Job{}, err
	}
	return decodeJob(fields)
}

// GetByUniqueKey reads the key and its holder in one script, so it never
// returns a job that released the key meanwhile.
func (b *Backend) GetByUniqueKey(ctx context.Context, key string) (kiq.Job, error) {
	return b.runJob(ctx, "lookup", key)
}

// queueIndex is the key listing one queue's jobs in a state, matching
// queuekey in the scripts.
func (b *Backend) queueIndex(state kiq.State, queue string) string {
	if state == kiq.StatePending {
		return b.prefix + "queue:" + queue
	}
	return b.prefix + "qstate:" + string(state) + ":" + queue
}

// List pages by offset into the state's index, or the queue's index for the
// state when filtered, so a page costs the same however many other jobs
// exist. One script call selects the page's jobs by their stored sizes, so
// only jobs within MaxBytes are loaded. Jobs changing state between pages
// may be skipped or repeated, and stale entries and jobs that change state
// or are deleted while the page is read are left out, so a page may hold
// fewer than Limit jobs before the last one. It holds none only at the end.
func (b *Backend) List(ctx context.Context, query backend.ListQuery) (kiq.JobList, error) {
	offset := int64(0)
	if query.Cursor != "" {
		parsed, err := strconv.ParseInt(query.Cursor, 10, 64)
		if err != nil || parsed < 0 {
			return kiq.JobList{}, backend.ErrInvalidCursor
		}
		offset = parsed
	}
	limit := int64(max(query.Limit, 0))
	list := kiq.JobList{Jobs: []kiq.Job{}}
	for {
		last := offset + min(limit, math.MaxInt64-offset)
		reply, err := b.run(ctx, "list", string(query.State), query.Queue, offset, last, limit, max(query.MaxBytes, 0), backend.ListJobOverhead)
		if err != nil {
			return kiq.JobList{}, err
		}
		values, ok := reply.([]any)
		if !ok || len(values) < 2 {
			return kiq.JobList{}, fmt.Errorf("unexpected list reply %T", reply)
		}
		consumed, _ := values[0].(int64)
		more := values[1] == int64(1)
		ids := make([]string, 0, len(values)-2)
		for _, value := range values[2:] {
			id, _ := value.(string)
			ids = append(ids, id)
		}
		jobs, err := b.getMany(ctx, ids)
		if err != nil {
			return kiq.JobList{}, err
		}
		for _, job := range jobs {
			if job.ID != "" && job.State == query.State && (query.Queue == "" || job.Queue == query.Queue) {
				list.Jobs = append(list.Jobs, job)
			}
		}
		if !more {
			return list, nil
		}
		offset += consumed
		// A window holding only stale entries continues in another bounded
		// call; consumed is zero only without a limit.
		if len(list.Jobs) > 0 || consumed == 0 {
			list.NextCursor = strconv.FormatInt(offset, 10)
			return list, nil
		}
	}
}

// getMany fetches jobs in one round trip; jobs deleted meanwhile have an
// empty ID.
func (b *Backend) getMany(ctx context.Context, ids []string) ([]kiq.Job, error) {
	pipe := b.client.Pipeline()
	commands := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		commands[i] = pipe.HGetAll(ctx, b.prefix+"job:"+id)
	}
	if _, err := pipe.Exec(ctx); err != nil && len(ids) > 0 {
		return nil, err
	}
	jobs := make([]kiq.Job, len(ids))
	for i, command := range commands {
		job, err := decodeJob(command.Val())
		command.SetVal(nil) // Release the raw reply; jobs hold their own copies.
		if err != nil && !errors.Is(err, backend.ErrNotFound) {
			return nil, err
		}
		jobs[i] = job
	}
	return jobs, nil
}

func (b *Backend) Tick(ctx context.Context, tick backend.Tick) (backend.TickResult, error) {
	if err := b.ensureLayout(ctx); err != nil {
		return backend.TickResult{}, err
	}
	limit := tick.Limit
	if limit <= 0 {
		limit = backend.DefaultTickLimit
	}
	workersBefore := ""
	if !tick.WorkersBefore.IsZero() {
		workersBefore = ms(tick.WorkersBefore)
	}
	replayBefore := ""
	if !tick.ReplayBefore.IsZero() {
		replayBefore = ms(tick.ReplayBefore)
	}
	checkedID, digest, valid := "", "", false
	for checks := 0; ; checks++ {
		reply, err := b.run(ctx, "tick", ms(tick.Now), ms(tick.CompletedBefore), ms(tick.DeadBefore), limit, workersBefore, replayBefore, checks < maxPayloadChecks, checkedID, digest, valid)
		if err != nil {
			return backend.TickResult{}, err
		}
		values, ok := reply.([]any)
		if ok && len(values) == 2 {
			checkedID = values[0].(string)
			digest, valid = checkLargeArgs(values[1].(string))
			continue
		}
		if !ok || len(values) != 4 {
			return backend.TickResult{}, fmt.Errorf("unexpected tick reply %T", reply)
		}
		count := func(value any) int { n, _ := value.(int64); return int(n) }
		return backend.TickResult{Promoted: count(values[0]), Expired: count(values[1]), Pruned: count(values[2]), WorkersPruned: count(values[3])}, nil
	}
}

// Queues reads every known queue in one script, so the summaries describe
// one instant. The script costs a few index reads per known queue name.
func (b *Backend) Queues(ctx context.Context, now time.Time) ([]kiq.QueueStats, error) {
	reply, err := b.run(ctx, "queues")
	if err != nil {
		return nil, err
	}
	values, ok := reply.([]any)
	if !ok || len(values)%2 != 0 {
		return nil, fmt.Errorf("unexpected queues reply %T", reply)
	}
	stats := make([]kiq.QueueStats, 0, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		name, ok := values[i].(string)
		if !ok {
			return nil, fmt.Errorf("unexpected queue name %T", values[i])
		}
		queue, err := decodeQueueStats(name, values[i+1], now)
		if err != nil {
			return nil, err
		}
		stats = append(stats, queue)
	}
	slices.SortFunc(stats, func(a, c kiq.QueueStats) int { return cmp.Compare(a.Name, c.Name) })
	return stats, nil
}

func setPaused(stats *kiq.QueueStats, at string) error {
	pausedAt, err := parseMS(at)
	if err != nil {
		return fmt.Errorf("queue %s pause time: %w", stats.Name, err)
	}
	stats.Paused, stats.PausedAt = true, &pausedAt
	return nil
}

// queueStats runs a script returning one queue's queuestats and decodes it.
func (b *Backend) queueStats(ctx context.Context, script, queue string, now time.Time, args ...any) (kiq.QueueStats, error) {
	reply, err := b.run(ctx, script, append([]any{queue}, args...)...)
	if err != nil {
		return kiq.QueueStats{}, err
	}
	return decodeQueueStats(queue, reply, now)
}

// decodeQueueStats decodes one queuestats result.
func decodeQueueStats(queue string, reply any, now time.Time) (kiq.QueueStats, error) {
	values, ok := reply.([]any)
	if !ok || len(values) != 3 {
		return kiq.QueueStats{}, fmt.Errorf("queue %s: unexpected summary %T", queue, reply)
	}
	stats := kiq.QueueStats{Name: queue}
	stats.Pending, _ = values[0].(int64)
	if score, ok := values[1].(string); ok {
		oldest, err := strconv.ParseFloat(score, 64)
		if err != nil {
			return kiq.QueueStats{}, fmt.Errorf("queue %s oldest score: %w", queue, err)
		}
		stats.LatencySeconds = max(0, float64(now.UnixMilli()-int64(oldest))/1000)
	}
	if at, ok := values[2].(string); ok {
		if err := setPaused(&stats, at); err != nil {
			return kiq.QueueStats{}, err
		}
	}
	return stats, nil
}

func (b *Backend) Queue(ctx context.Context, queue string, now time.Time) (kiq.QueueStats, error) {
	return b.queueStats(ctx, "queue", queue, now)
}

// PauseQueue records the pause in the paused hash, which every claim script
// call checks atomically with the claim.
func (b *Backend) PauseQueue(ctx context.Context, queue string, at time.Time) (kiq.QueueStats, error) {
	return b.queueStats(ctx, "pause", queue, at, ms(at))
}

func (b *Backend) ResumeQueue(ctx context.Context, queue string, now time.Time) (kiq.QueueStats, error) {
	return b.queueStats(ctx, "resume", queue, now)
}

// Stats reads the size of every state's index, the lifetime counters, and
// the size of the quarantine in one script, so they describe one instant.
func (b *Backend) Stats(ctx context.Context) (kiq.Stats, error) {
	args := make([]any, len(kiq.States))
	for i, state := range kiq.States {
		args[i] = string(state)
	}
	reply, err := b.run(ctx, "stats", args...)
	if err != nil {
		return kiq.Stats{}, err
	}
	values, ok := reply.([]any)
	if !ok || len(values) != len(kiq.States)+4 {
		return kiq.Stats{}, fmt.Errorf("unexpected stats reply %T", reply)
	}
	stats := kiq.Stats{States: map[kiq.State]int64{}}
	for i, state := range kiq.States {
		stats.States[state], _ = values[i].(int64)
	}
	for i, counter := range []*int64{&stats.Processed, &stats.Failed, &stats.Deferred} {
		// Counters are strings, which keep all 64 bits, or nil before use.
		if value, ok := values[len(kiq.States)+i].(string); ok {
			if *counter, err = strconv.ParseInt(value, 10, 64); err != nil {
				return kiq.Stats{}, fmt.Errorf("lifetime counter: %w", err)
			}
		}
	}
	stats.Quarantined, _ = values[len(values)-1].(int64)
	return stats, nil
}

func (b *Backend) RecordWorker(ctx context.Context, info kiq.WorkerInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	key := info.WorkerID + "/" + info.Instance
	_, err = b.run(ctx, "recordWorker", key, data, ms(info.LastSeen))
	return err
}

func (b *Backend) Workers(ctx context.Context, since time.Time) ([]kiq.WorkerInfo, error) {
	reply, err := b.run(ctx, "workers", ms(since))
	if err != nil {
		return nil, err
	}
	entries, ok := reply.([]any)
	if !ok || len(entries)%3 != 0 {
		return nil, fmt.Errorf("unexpected workers reply %T", reply)
	}
	workers := []kiq.WorkerInfo{}
	for i := 0; i < len(entries); i += 3 {
		var info kiq.WorkerInfo
		data, ok := entries[i].(string)
		if !ok {
			return nil, fmt.Errorf("unexpected worker description %T", entries[i])
		}
		if err := json.Unmarshal([]byte(data), &info); err != nil {
			return nil, err
		}
		seen, err := strconv.ParseInt(fmt.Sprint(entries[i+1]), 10, 64)
		if err != nil {
			return nil, err
		}
		info.LastSeen = time.UnixMilli(seen).UTC()
		active, ok := entries[i+2].(int64)
		if !ok {
			return nil, fmt.Errorf("unexpected worker active count %T", entries[i+2])
		}
		info.Active = int(active)
		workers = append(workers, info)
	}

	slices.SortFunc(workers, func(a, c kiq.WorkerInfo) int {
		return cmp.Or(cmp.Compare(a.WorkerID, c.WorkerID), cmp.Compare(a.Instance, c.Instance))
	})
	return workers, nil
}

func (b *Backend) Ping(ctx context.Context) error { return b.client.Ping(ctx).Err() }

func (b *Backend) Close() error { return b.client.Close() }
