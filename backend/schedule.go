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
// For creation, the name and initial version identify the operation and
// Next.Through is its timestamp. A replay returns its original result even
// after removal. The normal replay cutoff applies.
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

// CreationKey identifies a create operation across schedule removal.
// An update already requires a specific, never-reused version.
func (c ScheduleChange) CreationKey() string {
	if c.Expected != "" || c.Next == nil {
		return ""
	}
	return "schedule:" + c.Next.Version + ":" + c.Name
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
