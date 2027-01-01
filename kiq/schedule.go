package kiq

import "time"

// ScheduleRequest declares a named recurring job. Specify exactly one of
// Cron (five numeric fields) and IntervalSeconds. StartPaused applies only
// to the initial registration. Job must omit RunAt and UniqueKey.
type ScheduleRequest struct {
	Name            string         `json:"name"`
	Cron            string         `json:"cron,omitempty"`
	TimeZone        string         `json:"timeZone,omitempty"`
	IntervalSeconds int            `json:"intervalSeconds,omitempty"`
	SkipMissed      bool           `json:"skipMissed,omitempty"`
	AllowOverlap    bool           `json:"allowOverlap,omitempty"`
	StartPaused     bool           `json:"startPaused,omitempty"`
	Job             EnqueueRequest `json:"job"`
}

// Schedule summarizes a registration without loading job payloads. NextRun
// is absent while paused. LastRun and LastJobID describe the last enqueue,
// including a manual run, even after the job has been deleted.
type Schedule struct {
	Name            string     `json:"name"`
	Queue           string     `json:"queue"`
	Type            string     `json:"type"`
	Cron            string     `json:"cron,omitempty"`
	TimeZone        string     `json:"timeZone,omitempty"`
	IntervalSeconds int        `json:"intervalSeconds,omitempty"`
	SkipMissed      bool       `json:"skipMissed"`
	AllowOverlap    bool       `json:"allowOverlap"`
	Paused          bool       `json:"paused"`
	NextRun         *time.Time `json:"nextRun,omitempty"`
	LastRun         *time.Time `json:"lastRun,omitempty"`
	LastJobID       string     `json:"lastJobId,omitempty"`
}

// SchedulesResponse lists the deployment's schedules in name order.
type SchedulesResponse struct {
	Schedules []Schedule `json:"schedules"`
}
