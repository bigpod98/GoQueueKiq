package memory

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func cloneSchedule(s backend.ScheduleRecord) backend.ScheduleRecord {
	if s.NextRun != nil {
		next := *s.NextRun
		s.NextRun = &next
	}
	if s.LastRun != nil {
		last := *s.LastRun
		s.LastRun = &last
	}
	return s
}

func (b *Backend) Schedule(_ context.Context, name string) (backend.ScheduleRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	record, ok := b.schedules[name]
	if !ok {
		return backend.ScheduleRecord{}, backend.ErrNotFound
	}
	return cloneSchedule(record), nil
}

func (b *Backend) Schedules(context.Context) ([]kiq.Schedule, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]kiq.Schedule, 0, len(b.schedules))
	for _, name := range slices.Sorted(maps.Keys(b.schedules)) {
		out = append(out, cloneSchedule(b.schedules[name]).Schedule)
	}
	return out, nil
}

func (b *Backend) DueSchedules(_ context.Context, now time.Time, limit int) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := []string{}
	for name, s := range b.schedules {
		if s.NextRun != nil && !s.NextRun.After(now) {
			names = append(names, name)
		}
	}
	slices.SortFunc(names, func(a, c string) int {
		return cmp.Or(b.schedules[a].NextRun.Compare(*b.schedules[c].NextRun), cmp.Compare(a, c))
	})
	return names[:min(len(names), max(limit, 0))], nil
}

func (b *Backend) ChangeSchedule(_ context.Context, change backend.ScheduleChange) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	create := change.CreationKey()
	if create != "" {
		if r, seen, err := b.operation(create, change.Next.Through); err != nil || seen {
			return r.ok, err
		}
	}
	if b.schedules[change.Name].Version != change.Expected {
		return false, backend.ErrScheduleChanged
	}
	if change.Next == nil {
		delete(b.schedules, change.Name)
		return true, nil
	}
	next, applied := change.Next, true
	if prior := b.jobs[change.CheckID]; change.CheckID != "" && prior != nil && !prior.State.Terminal() {
		if change.IfBusy == nil {
			return false, backend.ErrScheduleBusy
		}
		next, applied = change.BusyRecord(), false
	} else if job := change.Job; job != nil {
		if _, seen, err := b.operation("enqueue:"+job.ID, job.CreatedAt); err != nil {
			return false, err
		} else if seen || b.jobs[job.ID] != nil {
			return false, backend.ErrScheduleChanged
		}
		b.insert(*job)
	}
	b.schedules[change.Name] = cloneSchedule(*next)
	if create != "" {
		b.remember(create, change.Next.Through, kiq.Job{}, applied)
	}
	return applied, nil
}
