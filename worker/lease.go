package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func (w *Worker) execute(parent context.Context, lease *kiq.Lease) {
	job := &Job{Job: lease.Job, changed: make(chan struct{}, 1)}
	log := w.log.With("jobId", job.ID, "type", job.Type, "queue", job.Queue, "attempt", job.Attempt)
	leaseCtx, cancel := context.WithCancelCause(context.WithValue(parent, jobKey{}, job))
	defer cancel(nil)
	ctx := leaseCtx
	var timeoutAt time.Time
	if job.TimeoutSeconds > 0 {
		var cancelTimeout context.CancelFunc
		timeoutAt = time.Now().Add(time.Duration(job.TimeoutSeconds) * time.Second)
		ctx, cancelTimeout = context.WithDeadlineCause(leaseCtx, timeoutAt, ErrTimeout)
		defer cancelTimeout()
	}
	validity := &leaseValidity{deadline: lease.LocalDeadline, cancel: cancel, lostSignal: make(chan struct{})}
	// A lease without client timing metadata has no proven local validity.
	if !validity.valid() {
		log.Warn("lease has no remaining conservative validity; discarding claim")
		return
	}
	hbCtx, stop := context.WithCancel(context.Background())
	var heartbeats sync.WaitGroup
	heartbeats.Go(func() { w.heartbeat(hbCtx, job, lease, validity, log) })
	defer func() { stop(); heartbeats.Wait() }()

	started := time.Now()
	err := w.call(ctx, job)
	// On-time results remain subject to cancellation, shutdown and lease
	// loss, but waiting for a heartbeat cannot time out the handler.
	if timeoutAt.IsZero() || time.Now().Before(timeoutAt) {
		ctx = leaseCtx
	} else if ctx.Err() == nil {
		// The deadline can pass before the timer runs. Preserve any first
		// cause already delivered to the handler.
		cancel(ErrTimeout)
	}
	// Settle the heartbeat already in flight before choosing the outcome.
	validity.waitHeartbeat()
	if !validity.valid() {
		log.Warn("lease lost; discarding result", "duration", time.Since(started))
		return
	}
	cause := context.Cause(ctx)
	var report kiq.FailRequest
	if err == nil && cause == nil {
		completeErr := w.acknowledge(validity, log, func(ctx context.Context) error {
			return w.options.Client.Complete(ctx, job.ID, lease.LeaseID)
		})
		if completeErr == nil {
			log.Info("job completed", "duration", time.Since(started))
			return
		}
		if !client.IsCode(completeErr, kiq.CodeCancellationRequested) {
			return
		}
		// Cancellation won after the handler returned. Unlike lease_lost,
		// this response proves completion was rejected under our live lease.
		// Use a separate fenced failure report and repeat only that operation
		// if its response is lost. acknowledge rechecks validity before sending.
		report = kiq.FailRequest{Code: kiq.FailureCancelled, Message: "cancelled"}
	} else {
		if request, ok := deferral(err); ok && cause == nil {
			var state kiq.State
			if w.acknowledge(validity, log, func(ctx context.Context) error {
				var err error
				state, err = w.options.Client.Defer(ctx, job.ID, lease.LeaseID, request)
				return err
			}) == nil {
				log.Info("job deferred", "code", request.Code, "error", err, "state", state, "deferrals", job.Deferrals+1, "duration", time.Since(started))
			}
			return
		}
		report = failure(ctx, err)
	}
	var state kiq.State
	if w.acknowledge(validity, log, func(ctx context.Context) error {
		var err error
		state, err = w.options.Client.Fail(ctx, job.ID, lease.LeaseID, report)
		return err
	}) == nil {
		log.Warn("job failed", "code", report.Code, "error", err, "state", state, "duration", time.Since(started))
	}
}

// leaseValidity coordinates renewal and reports. A heartbeat can observe the
// transition made by a concurrent report before that report's response arrives.
// Defer that loss decision until the bounded report finishes; confirmed results
// win, while an unconfirmed result stops retries on that evidence of loss.
type leaseValidity struct {
	lostSignal                              chan struct{}
	mu                                      sync.Mutex
	deadline                                time.Time
	lost, reporting, pendingLoss, confirmed bool
	hbDone                                  chan struct{}
	cancel                                  context.CancelCauseFunc
}

func (v *leaseValidity) valid() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return !v.lost && time.Now().Before(v.deadline)
}

func (v *leaseValidity) loseLocked() {
	if v.confirmed {
		return
	}
	if v.reporting {
		v.pendingLoss = true
		return
	}
	if !v.lost {
		v.lost = true
		close(v.lostSignal)
	}
	v.cancel(ErrLeaseLost)
}

func (v *leaseValidity) waitHeartbeat() {
	v.mu.Lock()
	done := v.hbDone
	v.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (w *Worker) heartbeat(root context.Context, job *Job, lease *kiq.Lease, v *leaseValidity, log *slog.Logger) {
	interval := time.Duration(min(max(1, lease.HeartbeatSeconds), max(1, w.options.LeaseSeconds/4))) * time.Second
	leaseLength := time.Duration(w.options.LeaseSeconds) * time.Second
	firstInterval := interval
	v.mu.Lock()
	if remaining := time.Until(v.deadline); remaining < interval {
		// A late fetch may leave less than one normal interval. Renew with
		// margin inside that monotonic budget, without waiting for Progress.
		firstInterval = max(time.Nanosecond, remaining/4)
	}
	v.mu.Unlock()
	ticker := time.NewTicker(firstInterval)
	defer ticker.Stop()
	firstHeartbeat := true
	var lastSent time.Time
	var progressDue <-chan time.Time
	for {
		v.mu.Lock()
		deadline := v.deadline
		v.mu.Unlock()
		expiry := time.NewTimer(max(0, time.Until(deadline)))
		select {
		case <-root.Done():
			expiry.Stop()
			return
		case <-expiry.C:
			v.mu.Lock()
			v.loseLocked()
			v.mu.Unlock()
			return
		case <-ticker.C:
		case <-progressDue:
		case <-job.changed:
			if wait := min(progressInterval, interval) - time.Since(lastSent); wait > 0 {
				expiry.Stop()
				if progressDue == nil {
					progressDue = time.After(wait)
				}
				continue
			}
		}
		expiry.Stop()
		progressDue = nil
		if firstHeartbeat {
			ticker.Reset(interval)
			firstHeartbeat = false
		}
		v.mu.Lock()
		if v.lost || v.confirmed || !time.Now().Before(v.deadline) {
			v.loseLocked()
			v.mu.Unlock()
			return
		}
		v.hbDone = make(chan struct{})
		deadline = v.deadline
		v.mu.Unlock()
		// Half an interval bounds a missed request, leaving recovery margin.
		ctx, done := context.WithDeadline(root, minTime(deadline, time.Now().Add(interval/2)))
		sent := time.Now()
		lastSent = sent
		response, err := w.options.Client.Heartbeat(ctx, job.ID, lease.LeaseID, job.heartbeatRequest(w.options.LeaseSeconds))
		done()
		v.mu.Lock()
		if root.Err() == nil {
			switch {
			case client.IsLeaseLost(err):
				v.loseLocked()
			case err != nil:
				if !time.Now().Before(v.deadline) {
					v.loseLocked()
				}
				if !v.confirmed {
					log.Warn("heartbeat failed", "error", err)
				}
			default:
				if !response.Stale {
					v.deadline = sent.Add(leaseLength - time.Millisecond)
				}
				if response.Cancel && !v.confirmed {
					v.cancel(ErrCancelled)
				}
			}
		}
		close(v.hbDone)
		v.hbDone = nil
		stop := v.lost || v.pendingLoss || v.confirmed || root.Err() != nil
		v.mu.Unlock()
		if stop {
			return
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// acknowledge returns nil only for a confirmed report. Every attempt and
// retry delay is bounded by known monotonic validity; heartbeats may extend
// that budget for subsequent attempts.
func (w *Worker) acknowledge(v *leaseValidity, log *slog.Logger, report func(context.Context) error) error {
	for attempt := 1; attempt <= 5; attempt++ {
		v.mu.Lock()
		if v.lost || !time.Now().Before(v.deadline) {
			v.loseLocked()
			v.mu.Unlock()
			log.Error("acknowledgement unconfirmed; lease validity exhausted")
			return ErrLeaseLost
		}
		v.reporting = true
		deadline := v.deadline
		v.mu.Unlock()
		ctx, cancel := context.WithDeadline(context.Background(), minTime(deadline, time.Now().Add(30*time.Second)))
		err := report(ctx)
		cancel()
		v.mu.Lock()
		v.reporting = false
		if err == nil {
			v.confirmed = true
			v.mu.Unlock()
			return nil
		}
		if v.pendingLoss || client.IsLeaseLost(err) {
			v.loseLocked()
		}
		lost := v.lost
		deadline = v.deadline
		v.mu.Unlock()
		if !lost && client.IsCode(err, kiq.CodeCancellationRequested) {
			return err
		}
		if lost || !client.Temporary(err) || attempt == 5 {
			log.Error("acknowledgement unconfirmed", "error", err, "attempts", attempt)
			if lost {
				return ErrLeaseLost
			}
			return err
		}
		until := time.Now().Add(time.Duration(attempt) * time.Second)
		for time.Now().Before(until) {
			v.mu.Lock()
			deadline = v.deadline
			valid := !v.lost && time.Now().Before(deadline)
			v.mu.Unlock()
			if !valid {
				break
			}
			timer := time.NewTimer(max(0, time.Until(minTime(deadline, until))))
			select {
			case <-timer.C:
			case <-v.lostSignal:
			}
			timer.Stop()
		}
	}
	return ErrLeaseLost
}
