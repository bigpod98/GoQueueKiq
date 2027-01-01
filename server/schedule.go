package server

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// nextRun computes the first instant strictly after now. A running interval
// stays on its original grid even when the tick is late by many periods.
func nextRun(s kiq.Schedule, now time.Time) (*time.Time, error) {
	var next time.Time
	switch {
	case s.IntervalSeconds > 0 && s.IntervalSeconds <= math.MaxInt32 && s.Cron == "" && s.TimeZone == "":
		period := int64(s.IntervalSeconds) * 1000
		delay := period
		if s.NextRun != nil {
			delay -= (now.UnixMilli() - s.NextRun.UnixMilli()) % period
		}
		next = now.Add(time.Duration(delay) * time.Millisecond)
	case s.IntervalSeconds == 0 && s.Cron != "":
		rule, err := parseCron(s.Cron, s.TimeZone)
		if err != nil {
			return nil, err
		}
		next, err = rule.next(now)
		if err != nil {
			return nil, err
		}
	default:
		return nil, invalid("use cron with optional timeZone or intervalSeconds between 1 and %d", math.MaxInt32)
	}
	if next.Year() < 0 || next.Year() > 9999 {
		return nil, invalid("next run is outside the supported UTC year range")
	}
	return &next, nil
}

func (e *Engine) scheduleTemplate(job kiq.EnqueueRequest) (string, error) {
	if job.RunAt != nil || job.UniqueKey != "" {
		return "", invalid("schedule job must omit runAt and uniqueKey")
	}
	if err := job.Validate(e.config.ArgsLimit); err != nil {
		return "", invalid("%s", err)
	}
	// Preserve omitted args until newJob applies the default. Encoding them
	// as an explicit null would make replay fail with an args limit below 4.
	template := struct {
		kiq.EnqueueRequest
		Args json.RawMessage `json:"args,omitempty"`
	}{job, job.Args}
	// Keep large arguments within the validated byte limit. In particular
	// HTML escaping can otherwise expand a valid payload up to sixfold.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(template); err != nil {
		return "", invalid("cannot encode schedule job")
	}
	return buf.String(), nil
}

// RegisterSchedule creates or updates a deployment-wide schedule. Changing
// the template or policies alone preserves the pending occurrence. A new
// cadence starts in the future. Operator pauses survive either change.
func (e *Engine) RegisterSchedule(ctx context.Context, req kiq.ScheduleRequest) (kiq.Schedule, error) {
	if !kiq.ValidName(req.Name) {
		return kiq.Schedule{}, invalid("invalid schedule name")
	}
	if len(req.Cron) > 512 || req.Cron != "" && strings.TrimSpace(req.Cron) == "" {
		return kiq.Schedule{}, invalid("invalid cron")
	}
	template, err := e.scheduleTemplate(req.Job)
	if err != nil {
		return kiq.Schedule{}, err
	}
	s := kiq.Schedule{
		Name: req.Name, Queue: req.Job.Queue, Type: req.Job.Type,
		Cron: strings.Join(strings.Fields(req.Cron), " "), TimeZone: req.TimeZone,
		IntervalSeconds: req.IntervalSeconds, SkipMissed: req.SkipMissed, AllowOverlap: req.AllowOverlap,
	}
	if s.Cron != "" {
		s.TimeZone = cmp.Or(s.TimeZone, "UTC")
	}
	for {
		if err := ctx.Err(); err != nil {
			return kiq.Schedule{}, err
		}
		old, err := e.backend.Schedule(ctx, req.Name)
		if err != nil && !errors.Is(err, backend.ErrNotFound) {
			return kiq.Schedule{}, err
		}
		record := backend.ScheduleRecord{Schedule: s, Template: template, Through: old.Through}
		record.Paused, record.LastRun, record.LastJobID = old.Paused, old.LastRun, old.LastJobID
		if old.Version == "" {
			record.Paused = req.StartPaused
		}
		if old.Version != "" && old.Cron == s.Cron && old.TimeZone == s.TimeZone && old.IntervalSeconds == s.IntervalSeconds {
			record.NextRun = old.NextRun
			if record.Schedule == old.Schedule && record.Template == old.Template {
				return old.Schedule, nil
			}
		} else {
			now := e.clock()
			if old.Version == "" || now.After(old.Through) {
				record.Through = now
			}
			next, err := nextRun(s, record.Through)
			if err != nil {
				return kiq.Schedule{}, err
			}
			if !record.Paused {
				record.NextRun = next
			}
		}
		record.Version = kiq.NewToken()
		_, err = e.backend.ChangeSchedule(ctx, backend.ScheduleChange{Name: s.Name, Expected: old.Version, Next: &record})
		if errors.Is(err, backend.ErrScheduleChanged) {
			continue // reconcile against the latest cursor and operator pause
		}
		if err != nil {
			return kiq.Schedule{}, err
		}
		return record.Schedule, nil
	}
}

// Schedules lists all registrations in name order.
func (e *Engine) Schedules(ctx context.Context) ([]kiq.Schedule, error) {
	return e.backend.Schedules(ctx)
}

func (e *Engine) schedule(ctx context.Context, name string) (backend.ScheduleRecord, error) {
	if !kiq.ValidName(name) {
		return backend.ScheduleRecord{}, invalid("invalid schedule name")
	}
	return e.backend.Schedule(ctx, name)
}

// RemoveSchedule forgets a registration without cancelling any of its jobs.
func (e *Engine) RemoveSchedule(ctx context.Context, name string) error {
	old, err := e.schedule(ctx, name)
	if err != nil {
		return err
	}
	_, err = e.backend.ChangeSchedule(ctx, backend.ScheduleChange{Name: name, Expected: old.Version})
	return err
}

// PauseSchedule stops automatic enqueues until resumed.
func (e *Engine) PauseSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return e.setSchedulePaused(ctx, name, true)
}

// ResumeSchedule starts a paused schedule at the next future occurrence.
func (e *Engine) ResumeSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return e.setSchedulePaused(ctx, name, false)
}

func (e *Engine) setSchedulePaused(ctx context.Context, name string, paused bool) (kiq.Schedule, error) {
	s, err := e.schedule(ctx, name)
	if err != nil || s.Paused == paused {
		return s.Schedule, err
	}
	change := backend.ScheduleChange{Name: name, Expected: s.Version, Next: &s}
	s.Paused, s.NextRun, s.Version = paused, nil, kiq.NewToken()
	if now := e.clock(); now.After(s.Through) {
		s.Through = now
	}
	if !paused {
		s.NextRun, err = nextRun(s.Schedule, s.Through)
		if err != nil {
			return kiq.Schedule{}, err
		}
	}
	if _, err := e.backend.ChangeSchedule(ctx, change); err != nil {
		return kiq.Schedule{}, err
	}
	return s.Schedule, nil
}

// RunSchedule enqueues a manual run, even while paused. It respects the
// overlap setting and leaves the automatic cursor alone. Do not retry on a
// version mismatch: a lost response may have already created this job.
func (e *Engine) RunSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	s, err := e.schedule(ctx, name)
	if err != nil {
		return kiq.Schedule{}, err
	}
	if _, err := e.fire(ctx, &s, e.clock(), false); err != nil {
		return kiq.Schedule{}, err
	}
	return s.Schedule, nil
}

// fire proposes a primary update and, for an automatic occurrence with
// overlap disabled, an alternate cursor-only update. Storage checks both
// the version and the previous job's state inside the same transition.
func (e *Engine) fire(ctx context.Context, s *backend.ScheduleRecord, now time.Time, automatic bool) (bool, error) {
	change := backend.ScheduleChange{Name: s.Name, Expected: s.Version, Next: s}
	s.Version = kiq.NewToken()
	if automatic {
		missed := s.SkipMissed && now.Sub(*s.NextRun) >= e.config.TickInterval
		next, err := nextRun(s.Schedule, now)
		if err != nil {
			return false, err
		}
		s.NextRun, s.Through = next, now
		if missed {
			_, err := e.backend.ChangeSchedule(ctx, change)
			return false, err
		}
	}
	if !s.AllowOverlap && s.LastJobID != "" {
		change.CheckID = s.LastJobID
		if automatic {
			skip := s.Schedule
			change.IfBusy = &skip
		}
	}
	var req kiq.EnqueueRequest
	if json.Unmarshal([]byte(s.Template), &req) != nil || req.Queue != s.Queue || req.Type != s.Type ||
		req.UniqueKey != "" || req.RunAt != nil || req.Validate(e.config.ArgsLimit) != nil {
		return false, errors.New("invalid stored schedule template")
	}
	job := newJob(req, now)
	change.Job = &job
	s.LastRun, s.LastJobID = &now, job.ID
	applied, err := e.backend.ChangeSchedule(ctx, change)
	if err == nil && applied {
		e.signal()
	}
	return applied, err
}

func (e *Engine) tickSchedules(ctx context.Context, now time.Time) (int, error) {
	names, err := e.backend.DueSchedules(ctx, now, backend.DefaultTickLimit)
	if err != nil {
		return 0, err
	}
	count := 0
	var firstErr error
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		s, err := e.backend.Schedule(ctx, name)
		if errors.Is(err, backend.ErrNotFound) {
			continue // removed after selection
		}
		if err == nil && s.NextRun != nil && !s.NextRun.After(now) {
			var created bool
			created, err = e.fire(ctx, &s, now, true)
			if created {
				count++
			}
		}
		if err != nil && !errors.Is(err, backend.ErrScheduleChanged) && firstErr == nil {
			firstErr = err // a bad template must not block other schedules
		}
	}
	return count, firstErr
}
