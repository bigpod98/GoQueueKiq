package backend

import (
	"errors"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

var (
	ErrScheduleChanged = errors.New("schedule changed")
	ErrScheduleBusy    = errors.New("previous schedule job unfinished")
)

// ScheduleRecord includes the engine's private scheduling state. Version
// is fresh on every write, including recreation under the same name.
// Through fences clock regression on changes to the cadence. Template is
// an opaque encoded job request stored separately from listable metadata.
type ScheduleRecord struct {
	kiq.Schedule
	Version  string    `json:"version"`
	Through  time.Time `json:"through"`
	Template string    `json:"-"`
}

// ScheduleChange atomically replaces a version, optionally creating a
// fresh pending job without a unique key. Expected is empty for creation,
// Next is nil for removal. A version mismatch returns ErrScheduleChanged.
// When CheckID names an unfinished job, use IfBusy in place of Next.Schedule
// without enqueuing and return false, or reject with ErrScheduleBusy if
// IfBusy is nil. A missing or terminal job satisfies the check. Return true
// for the primary change.
type ScheduleChange struct {
	Name     string
	Expected string
	Next     *ScheduleRecord
	Job      *kiq.Job
	CheckID  string
	IfBusy   *kiq.Schedule
}

// BusyRecord is the alternate update with the same version and template.
func (c ScheduleChange) BusyRecord() *ScheduleRecord {
	if c.IfBusy == nil {
		return nil
	}
	record := *c.Next
	record.Schedule = *c.IfBusy
	return &record
}
