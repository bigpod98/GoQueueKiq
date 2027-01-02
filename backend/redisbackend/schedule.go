package redisbackend

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

func (b *Backend) Schedule(ctx context.Context, name string) (backend.ScheduleRecord, error) {
	var record backend.ScheduleRecord
	reply, err := b.run(ctx, "schedule", name)
	if err != nil {
		return record, err
	}
	fields, ok := reply.([]any)
	if !ok || len(fields) != 2 {
		return record, errors.New("invalid schedule reply")
	}
	data, _ := fields[0].(string)
	template, ok := fields[1].(string)
	if !ok || json.Unmarshal([]byte(data), &record) != nil || record.Name != name || record.Version == "" {
		return backend.ScheduleRecord{}, errors.New("invalid stored schedule")
	}
	record.Template = template
	return record, nil
}

func (b *Backend) Schedules(ctx context.Context) ([]kiq.Schedule, error) {
	if err := b.ensureLayout(ctx); err != nil {
		return nil, err
	}
	data, err := b.client.HVals(ctx, b.prefix+"schedules").Result()
	if err != nil {
		return nil, err
	}
	out := make([]kiq.Schedule, len(data))
	for i, raw := range data {
		if json.Unmarshal([]byte(raw), &out[i]) != nil {
			return nil, errors.New("invalid stored schedule")
		}
	}
	slices.SortFunc(out, func(a, c kiq.Schedule) int { return cmp.Compare(a.Name, c.Name) })
	return out, nil
}

func (b *Backend) DueSchedules(ctx context.Context, now time.Time, limit int) ([]string, error) {
	if err := b.ensureLayout(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []string{}, nil
	}
	return b.client.ZRangeByScore(ctx, b.prefix+"schedule:due", &redis.ZRangeBy{
		Min: "-inf", Max: ms(now), Count: int64(limit),
	}).Result()
}

func scheduleArgs(record *backend.ScheduleRecord) (string, string, error) {
	if record == nil {
		return "", "", nil
	}
	data, err := json.Marshal(record)
	return string(data), msPointer(record.NextRun), err
}

func (b *Backend) ChangeSchedule(ctx context.Context, change backend.ScheduleChange) (bool, error) {
	next, due, err := scheduleArgs(change.Next)
	if err != nil {
		return false, err
	}
	busy, busyDue, err := scheduleArgs(change.BusyRecord())
	if err != nil {
		return false, err
	}
	var template, through string
	if change.Next != nil {
		template, through = change.Next.Template, ms(change.Next.Through)
	}
	args := []any{change.Name, change.Expected, next, due, template, change.CheckID, busy, busyDue, change.CreationKey(), through}
	if job := change.Job; job != nil {
		args = append(args, job.ID, string(job.State), job.Queue, ms(job.RunAt), ms(job.CreatedAt))
		args = append(args, encodeJob(*job)...)
	}
	reply, err := b.run(ctx, "changeSchedule", args...)
	return reply == int64(1), err
}
