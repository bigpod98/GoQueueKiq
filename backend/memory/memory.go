// Package memory is an in-process backend for tests and single-process use.
// It loses every job when the process exits.
package memory

import (
	"cmp"
	"container/heap"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Backend stores jobs in memory.
type Backend struct {
	mu         sync.Mutex
	jobs       map[string]*kiq.Job
	schedules  map[string]backend.ScheduleRecord
	unique     map[string]string
	queues     map[string]bool
	paused     map[string]time.Time
	workers    map[string]*workerPresence
	workerSeen workerHeap
	processed  int64
	failed     int64
	deferred   int64

	indexes      map[indexKey][]*kiq.Job
	leaseWorkers map[string]kiq.WorkerInfo
	renewedAt    map[string]time.Time
	// reports records, per job, the report that moved it out of active
	// under its current lease; Claim and Retry clear it.
	reports         map[string]report
	receipts        map[string]*receipt
	receiptAge      receiptHeap
	replayBefore    time.Time
	hasReplayCutoff bool
}

var _ backend.Backend = (*Backend)(nil)

// Report operations.
const (
	opComplete = "complete"
	opFail     = "fail"
	opDefer    = "defer"
)

// report is the operation that ended a lease and the state it produced.
type report struct {
	op    string
	state kiq.State
}

// New creates an empty backend.
func New() *Backend {
	return &Backend{
		jobs:         map[string]*kiq.Job{},
		schedules:    map[string]backend.ScheduleRecord{},
		unique:       map[string]string{},
		queues:       map[string]bool{},
		paused:       map[string]time.Time{},
		workers:      map[string]*workerPresence{},
		reports:      map[string]report{},
		indexes:      map[indexKey][]*kiq.Job{},
		leaseWorkers: map[string]kiq.WorkerInfo{},
		renewedAt:    map[string]time.Time{},
		receipts:     map[string]*receipt{},
	}
}

func clone(job *kiq.Job) kiq.Job {
	out := *job
	out.Args = slices.Clone(job.Args)
	out.Requires = maps.Clone(job.Requires)
	if job.StartedAt != nil {
		value := *job.StartedAt
		out.StartedAt = &value
	}
	if job.FinishedAt != nil {
		value := *job.FinishedAt
		out.FinishedAt = &value
	}
	if job.LeaseDeadline != nil {
		value := *job.LeaseDeadline
		out.LeaseDeadline = &value
	}
	if job.Progress != nil {
		value := *job.Progress
		out.Progress = &value
	}
	if job.LastError != nil {
		value := *job.LastError
		out.LastError = &value
	}
	if job.LastDeferral != nil {
		value := *job.LastDeferral
		out.LastDeferral = &value
	}
	return out
}

func (b *Backend) Enqueue(_ context.Context, job kiq.Job) (kiq.Job, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := "enqueue:" + job.ID
	if r, ok, err := b.operation(key, job.CreatedAt); err != nil || ok {
		return r.job, r.ok, err
	}
	// Also protect pre-receipt jobs during upgrades.
	if stored := b.jobs[job.ID]; stored != nil {
		b.remember(key, job.CreatedAt, clone(stored), false)
		return clone(stored), false, nil
	}
	if job.UniqueKey != "" {
		if holder := b.holder(job.UniqueKey); holder != nil {
			b.remember(key, job.CreatedAt, clone(holder), false)
			return clone(holder), false, nil
		}
		b.unique[job.UniqueKey] = job.ID
	}
	stored := b.insert(job)
	b.remember(key, job.CreatedAt, clone(stored), true)
	return clone(stored), true, nil
}

// insert adds a fresh job and its indexes under b.mu.
func (b *Backend) insert(job kiq.Job) *kiq.Job {
	stored := clone(&job)
	b.jobs[job.ID] = &stored
	b.addIndex(&stored)
	b.queues[job.Queue] = true
	return &stored
}

func (b *Backend) Claim(_ context.Context, claim backend.Claim) (kiq.Job, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	key := "claim:" + claim.LeaseID
	if r, ok, err := b.operation(key, claim.Now); err != nil || ok {
		return r.job, r.ok, err
	}
	for _, queue := range claim.Queues {
		if _, paused := b.paused[queue]; paused {
			continue
		}
		var best *kiq.Job
		for _, job := range b.indexes[indexKey{kiq.StatePending, queue}] {
			// The empty queue index also contains jobs from named queues.
			if job.Queue == queue && backend.Matches(job.Requires, claim.Labels) {
				best = job
				break
			}
		}
		if best == nil {
			continue
		}
		defer b.updateIndex(best)()
		if info := b.workers[claim.WorkerID+"/"+claim.Instance]; info != nil {
			b.leaseWorkers[best.ID] = info.WorkerInfo
		}
		now, deadline := claim.Now, claim.Deadline
		best.State = kiq.StateActive
		best.Attempt++
		best.StartedAt = &now
		best.LeaseDeadline = &deadline
		best.LeaseID = claim.LeaseID
		best.WorkerID = claim.WorkerID
		best.Instance = claim.Instance
		best.Progress = nil
		delete(b.reports, best.ID)
		b.remember(key, claim.Now, clone(best), true)
		return clone(best), true, nil
	}
	b.remember(key, claim.Now, kiq.Job{}, false)
	return kiq.Job{}, false, nil
}

// holder returns the unfinished job holding a unique key, or nil.
func (b *Backend) holder(key string) *kiq.Job {
	job := b.jobs[b.unique[key]]
	if job == nil || job.State.Terminal() || job.UniqueKey != key {
		return nil
	}
	return job
}

// leased returns the job if the lease is live at now: the job is active
// under it and now is before the deadline.
func (b *Backend) leased(lease backend.LeaseRef, now time.Time) (*kiq.Job, error) {
	job, ok := b.jobs[lease.JobID]
	if !ok {
		return nil, backend.ErrNotFound
	}
	if job.State != kiq.StateActive || job.LeaseID != lease.LeaseID || (lease.WorkerID != "" && job.WorkerID != lease.WorkerID) ||
		job.LeaseDeadline == nil || !now.Before(*job.LeaseDeadline) {
		return job, backend.ErrLeaseLost
	}
	return job, nil
}

// replay returns the state recorded when the same operation under the same
// lease and holder moved the job out of active.
func (b *Backend) replay(job *kiq.Job, lease backend.LeaseRef, op string) (kiq.State, bool) {
	if job == nil || job.State == kiq.StateActive || job.LeaseID != lease.LeaseID || (lease.WorkerID != "" && job.WorkerID != lease.WorkerID) {
		return "", false
	}
	recorded, ok := b.reports[job.ID]
	return recorded.state, ok && recorded.op == op
}

func (b *Backend) Heartbeat(_ context.Context, lease backend.LeaseRef, now, deadline time.Time, progress *kiq.Progress) (kiq.HeartbeatResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, err := b.leased(lease, now)
	if err != nil {
		return kiq.HeartbeatResponse{}, err
	}
	last, renewed := b.renewedAt[job.ID]
	if now.Before(*job.StartedAt) || (renewed && !now.After(last)) {
		return kiq.HeartbeatResponse{Deadline: *job.LeaseDeadline, Cancel: job.CancelRequested, Stale: true}, nil
	}
	defer b.updateIndex(job)()
	b.renewedAt[job.ID] = now
	if _, ok := b.workers[job.WorkerID+"/"+job.Instance]; !ok {
		if info, saved := b.leaseWorkers[job.ID]; saved {
			presence := &workerPresence{WorkerInfo: info}
			b.workers[job.WorkerID+"/"+job.Instance] = presence
			heap.Push(&b.workerSeen, presence)
		}
	}
	job.LeaseDeadline = &deadline
	b.refreshWorker(job.WorkerID, job.Instance, now)
	if progress != nil {
		value := *progress
		job.Progress = &value
	}
	return kiq.HeartbeatResponse{Deadline: deadline, Cancel: job.CancelRequested}, nil
}

func (b *Backend) finish(job *kiq.Job, state kiq.State, now time.Time) {
	job.State = state
	job.FinishedAt = &now
	job.LeaseDeadline = nil
	if job.UniqueKey != "" && b.unique[job.UniqueKey] == job.ID {
		delete(b.unique, job.UniqueKey)
	}
}

func (b *Backend) Complete(_ context.Context, lease backend.LeaseRef, now time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, err := b.leased(lease, now)
	if _, ok := b.replay(job, lease, opComplete); ok {
		return nil
	}
	if err != nil {
		return err
	}
	if job.CancelRequested {
		return backend.ErrCancellationRequested
	}
	defer b.updateIndex(job)()
	b.finish(job, kiq.StateCompleted, now)
	b.processed++
	b.reports[job.ID] = report{opComplete, job.State}
	return nil
}

func (b *Backend) Fail(_ context.Context, lease backend.LeaseRef, failure backend.Failure) (kiq.State, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, err := b.leased(lease, failure.Now)
	if state, ok := b.replay(job, lease, opFail); ok {
		return state, nil
	}
	if err != nil {
		return "", err
	}
	defer b.updateIndex(job)()
	failed := failure.Error
	job.LastError = &failed
	b.processed++
	b.failed++
	switch {
	case job.CancelRequested:
		b.finish(job, kiq.StateCancelled, failure.Now)
	case failure.RetryAt != nil && job.Attempt < job.MaxAttempts:
		job.State = kiq.StateRetrying
		job.RunAt = *failure.RetryAt
		job.LeaseDeadline = nil
	default:
		b.finish(job, kiq.StateDead, failure.Now)
	}
	b.reports[job.ID] = report{opFail, job.State}
	return job.State, nil
}

func (b *Backend) Defer(_ context.Context, lease backend.LeaseRef, deferral backend.Deferral) (kiq.State, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, err := b.leased(lease, deferral.Now)
	if state, ok := b.replay(job, lease, opDefer); ok {
		return state, nil
	}
	if err != nil {
		return "", err
	}
	defer b.updateIndex(job)()
	reason := deferral.Reason
	job.LastDeferral = &reason
	job.Deferrals++
	b.deferred++
	switch {
	case job.CancelRequested:
		b.processed++
		b.failed++
		b.finish(job, kiq.StateCancelled, deferral.Now)
	case job.Deferrals > job.MaxDeferrals:
		failed := deferral.Error
		job.LastError = &failed
		b.processed++
		b.failed++
		b.finish(job, kiq.StateDead, deferral.Now)
	default:
		job.Attempt--
		job.State = kiq.StateDeferred
		job.RunAt = deferral.RunAt
		job.LeaseDeadline = nil
	}
	b.reports[job.ID] = report{opDefer, job.State}
	return job.State, nil
}

func (b *Backend) Cancel(_ context.Context, id string, now time.Time) (kiq.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, ok := b.jobs[id]
	if !ok {
		return kiq.Job{}, backend.ErrNotFound
	}
	defer b.updateIndex(job)()
	switch {
	case job.State == kiq.StateActive:
		job.CancelRequested = true
	case !job.State.Terminal():
		job.CancelRequested = true
		b.finish(job, kiq.StateCancelled, now)
	}
	return clone(job), nil
}

func (b *Backend) Retry(_ context.Context, id string, now time.Time) (kiq.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, ok := b.jobs[id]
	if !ok {
		return kiq.Job{}, backend.ErrNotFound
	}
	if job.State != kiq.StateDead && job.State != kiq.StateCancelled {
		return kiq.Job{}, backend.ErrNotRetryable
	}
	if job.UniqueKey != "" {
		if holder := b.holder(job.UniqueKey); holder != nil && holder.ID != id {
			return kiq.Job{}, backend.ErrUniqueConflict
		}
		b.unique[job.UniqueKey] = id
	}
	defer b.updateIndex(job)()
	delete(b.reports, id)
	job.State = kiq.StatePending
	job.Attempt = 0
	job.Deferrals = 0
	job.RunAt = now
	job.CancelRequested = false
	job.FinishedAt = nil
	job.Progress = nil
	return clone(job), nil
}

func (b *Backend) Delete(_ context.Context, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, ok := b.jobs[id]
	if !ok {
		return backend.ErrNotFound
	}
	if !job.State.Terminal() {
		return backend.ErrNotTerminal
	}
	b.deleteJob(job)
	return nil
}

// deleteJob removes a terminal job and its indexes under b.mu.
func (b *Backend) deleteJob(job *kiq.Job) {
	b.removeIndex(job)
	delete(b.leaseWorkers, job.ID)
	delete(b.jobs, job.ID)
	delete(b.reports, job.ID)
}

func (b *Backend) Get(_ context.Context, id string) (kiq.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job, ok := b.jobs[id]
	if !ok {
		return kiq.Job{}, backend.ErrNotFound
	}
	return clone(job), nil
}

func (b *Backend) GetByUniqueKey(_ context.Context, key string) (kiq.Job, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	job := b.holder(key)
	if job == nil {
		return kiq.Job{}, backend.ErrNotFound
	}
	return clone(job), nil
}

// Score orders jobs within a state the way List does.
func Score(job *kiq.Job) time.Time {
	switch {
	case job.State == kiq.StateActive && job.LeaseDeadline != nil:
		return *job.LeaseDeadline
	case job.State.Terminal() && job.FinishedAt != nil:
		return *job.FinishedAt
	default:
		return job.RunAt
	}
}

// stateSnapshot permits iteration while changing the index.
func (b *Backend) stateSnapshot(state kiq.State) []*kiq.Job {
	return slices.Clone(b.indexes[indexKey{state, ""}])
}

// listSize is what listing a job charges against ListQuery.MaxBytes.
func listSize(job *kiq.Job) int {
	size := backend.ListJobOverhead + len(job.Args)
	for key, value := range job.Requires {
		size += len(key) + len(value)
	}
	if job.Progress != nil {
		size += len(job.Progress.Message)
	}
	if job.LastError != nil {
		size += len(job.LastError.Message)
	}
	if job.LastDeferral != nil {
		size += len(job.LastDeferral.Message)
	}
	return size
}

func (b *Backend) List(_ context.Context, query backend.ListQuery) (kiq.JobList, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	matched := b.indexes[indexKey{query.State, query.Queue}]
	list := kiq.JobList{Jobs: []kiq.Job{}}
	var offset int64
	if query.Cursor != "" {
		parsed, err := strconv.ParseInt(query.Cursor, 10, 64)
		if err != nil || parsed < 0 {
			return kiq.JobList{}, backend.ErrInvalidCursor
		}
		offset = parsed
	}
	if offset >= int64(len(matched)) {
		return list, nil
	}
	end := int(offset)
	stop := end + min(max(query.Limit, 0), len(matched)-end)
	for size := 0; end < stop; end++ {
		job := matched[end]
		size += listSize(job)
		if query.MaxBytes > 0 && size > query.MaxBytes && len(list.Jobs) > 0 {
			break
		}
		list.Jobs = append(list.Jobs, clone(job))
	}
	if end < len(matched) {
		list.NextCursor = strconv.Itoa(end)
	}
	return list, nil
}

func (b *Backend) Tick(_ context.Context, tick backend.Tick) (backend.TickResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	limit := tick.Limit
	if limit <= 0 {
		limit = backend.DefaultTickLimit
	}
	if !tick.ReplayBefore.IsZero() && (!b.hasReplayCutoff || tick.ReplayBefore.After(b.replayBefore)) {
		b.replayBefore, b.hasReplayCutoff = tick.ReplayBefore, true
	}
	b.expireReceipts(limit)
	var result backend.TickResult
	for _, state := range []kiq.State{kiq.StateScheduled, kiq.StateRetrying, kiq.StateDeferred} {
		for _, job := range b.stateSnapshot(state) {
			if result.Promoted >= limit || job.RunAt.After(tick.Now) {
				break
			}
			b.removeIndex(job)
			job.State = kiq.StatePending
			b.addIndex(job)
			result.Promoted++
		}
	}
	for _, job := range b.stateSnapshot(kiq.StateActive) {
		if result.Expired >= limit || job.LeaseDeadline.After(tick.Now) {
			break
		}
		b.removeIndex(job)
		job.LastError = &kiq.JobError{Code: kiq.FailureLeaseExpired, Attempt: job.Attempt, At: tick.Now}
		b.processed++
		b.failed++
		switch {
		case job.CancelRequested:
			b.finish(job, kiq.StateCancelled, tick.Now)
		case job.Attempt >= job.MaxAttempts:
			b.finish(job, kiq.StateDead, tick.Now)
		default:
			job.State = kiq.StatePending
			job.RunAt = tick.Now
			job.LeaseDeadline = nil
		}
		b.addIndex(job)
		delete(b.leaseWorkers, job.ID)
		delete(b.renewedAt, job.ID)
		result.Expired++
	}
	for _, step := range []struct {
		state  kiq.State
		before time.Time
	}{{kiq.StateCompleted, tick.CompletedBefore}, {kiq.StateCancelled, tick.CompletedBefore}, {kiq.StateDead, tick.DeadBefore}} {
		for _, job := range b.stateSnapshot(step.state) {
			if result.Pruned >= limit || !job.FinishedAt.Before(step.before) {
				break
			}
			b.deleteJob(job)
			result.Pruned++
		}
	}
	if !tick.WorkersBefore.IsZero() {
		for result.WorkersPruned < limit && len(b.workerSeen) > 0 {
			oldest := b.workerSeen[0]
			if !oldest.LastSeen.Before(tick.WorkersBefore) {
				break
			}
			heap.Pop(&b.workerSeen)
			delete(b.workers, oldest.WorkerID+"/"+oldest.Instance)
			result.WorkersPruned++
		}
	}
	return result, nil
}

func (b *Backend) Queues(_ context.Context, now time.Time) ([]kiq.QueueStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	stats := []kiq.QueueStats{}
	for _, name := range slices.Sorted(maps.Keys(b.queues)) {
		stats = append(stats, b.queue(name, now))
	}
	return stats, nil
}

// queue is called under b.mu.
func (b *Backend) queue(name string, now time.Time) kiq.QueueStats {
	pending := b.indexes[indexKey{kiq.StatePending, name}]
	queue := kiq.QueueStats{Name: name, Pending: int64(len(pending))}
	if len(pending) > 0 {
		queue.LatencySeconds = max(0, now.Sub(pending[0].RunAt).Seconds())
	}
	if at, ok := b.paused[name]; ok {
		queue.Paused, queue.PausedAt = true, &at
	}
	return queue
}

func (b *Backend) Queue(_ context.Context, name string, now time.Time) (kiq.QueueStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.queue(name, now), nil
}

func (b *Backend) PauseQueue(_ context.Context, name string, at time.Time) (kiq.QueueStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.paused[name]; !ok {
		b.paused[name] = at
	}
	b.queues[name] = true
	return b.queue(name, at), nil
}

func (b *Backend) ResumeQueue(_ context.Context, name string, now time.Time) (kiq.QueueStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.paused, name)
	return b.queue(name, now), nil
}

// Stats counts jobs and outcomes. Quarantined stays zero: jobs are held as
// Go values, so there are no stored records to find damaged.
func (b *Backend) Stats(context.Context) (kiq.Stats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	stats := kiq.Stats{States: map[kiq.State]int64{}, Processed: b.processed, Failed: b.failed, Deferred: b.deferred}
	for _, state := range kiq.States {
		stats.States[state] = 0
	}
	for _, job := range b.jobs {
		stats.States[job.State]++
	}
	return stats, nil
}

func (b *Backend) RecordWorker(_ context.Context, info kiq.WorkerInfo) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Round-trip through JSON so stored entries share no maps or slices.
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	var stored kiq.WorkerInfo
	if err := json.Unmarshal(data, &stored); err != nil {
		return err
	}
	key := info.WorkerID + "/" + info.Instance
	if previous, ok := b.workers[key]; ok {
		if previous.LastSeen.After(info.LastSeen) {
			return nil
		}
		previous.WorkerInfo = stored
		heap.Fix(&b.workerSeen, previous.index)
	} else {
		presence := &workerPresence{WorkerInfo: stored}
		b.workers[key] = presence
		heap.Push(&b.workerSeen, presence)
	}
	return nil
}

// refreshWorker is called under b.mu, preserving the fetched description.
func (b *Backend) refreshWorker(workerID, instance string, now time.Time) {
	key := workerID + "/" + instance
	if info, ok := b.workers[key]; ok && now.After(info.LastSeen) {
		info.LastSeen = now
		heap.Fix(&b.workerSeen, info.index)
	}
}

func (b *Backend) Workers(_ context.Context, since time.Time) ([]kiq.WorkerInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	counts := map[string]int{}
	for _, job := range b.jobs {
		if job.State == kiq.StateActive {
			counts[job.WorkerID+"/"+job.Instance]++
		}
	}
	workers := []kiq.WorkerInfo{}
	for key, presence := range b.workers {
		info := presence.WorkerInfo
		if info.LastSeen.Before(since) {
			continue
		}
		info.Active = counts[key]
		info.Queues = slices.Clone(info.Queues)
		info.Labels = maps.Clone(info.Labels)
		workers = append(workers, info)
	}
	slices.SortFunc(workers, func(a, c kiq.WorkerInfo) int {
		return cmp.Or(cmp.Compare(a.WorkerID, c.WorkerID), cmp.Compare(a.Instance, c.Instance))
	})
	return workers, nil
}

func (b *Backend) Ping(context.Context) error { return nil }

func (b *Backend) Close() error { return nil }
