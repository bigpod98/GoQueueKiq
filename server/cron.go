package server

import (
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // kiqd also runs in a scratch image without system zoneinfo.
)

// Cron uses the five numeric fields of traditional crontab. Keeping each
// field as a bit set makes matching independent of list and range lengths.
type cronField uint64

func (f cronField) has(n int) bool { return f&(1<<n) != 0 }

func parseField(expr string, low, high int) (cronField, bool) {
	number := func(s string) int {
		if s == "" || strings.Trim(s, "0123456789") != "" {
			return -1
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			return -1
		}
		return n
	}
	var field cronField
	for part := range strings.SplitSeq(expr, ",") {
		span, stride, stepped := strings.Cut(part, "/")
		step := 1
		if stepped {
			step = number(stride)
			if step < 1 || step > high-low+1 {
				return 0, false
			}
		}
		first, last := low, high
		if span != "*" {
			start, end, ranged := strings.Cut(span, "-")
			first = number(start)
			last = first
			if ranged {
				last = number(end)
			} else if stepped {
				return 0, false
			}
			if first < low || last < first || last > high {
				return 0, false
			}
		}
		for n := first; n <= last; n += step {
			field |= 1 << n
		}
	}
	return field, field != 0
}

type cronRule struct {
	minute, hour, day, month, weekday cronField
	eitherDay                         bool
	zone                              *time.Location
}

func parseCron(expr, zone string) (cronRule, error) {
	var rule cronRule
	// A system zoneinfo tree can contain machine-specific files and
	// alternate databases that other engines (including kiqd) don't have.
	if len(expr) > 512 || len(zone) > 128 || zone == "" || zone == "Local" ||
		zone == "localtime" || zone == "posixrules" || strings.HasPrefix(zone, "right/") ||
		strings.HasPrefix(zone, "posix/") || strings.ContainsAny(zone, ".\\") || strings.Contains(zone, "//") {
		return rule, invalid("invalid cron or timeZone")
	}
	parts := strings.Fields(expr)
	if len(parts) != 5 {
		return rule, invalid("cron requires minute, hour, day of month, month and day of week")
	}
	for i, field := range []struct {
		set       *cronField
		low, high int
	}{
		{&rule.minute, 0, 59}, {&rule.hour, 0, 23}, {&rule.day, 1, 31},
		{&rule.month, 1, 12}, {&rule.weekday, 0, 7},
	} {
		value, ok := parseField(parts[i], field.low, field.high)
		if !ok {
			return rule, invalid("invalid cron field %d", i+1)
		}
		*field.set = value
	}
	rule.eitherDay = parts[2] != "*" && parts[4] != "*"
	if rule.weekday.has(7) {
		rule.weekday |= 1 // Sunday
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return rule, invalid("unknown timeZone")
	}
	rule.zone = loc
	return rule, nil
}

func (r cronRule) matchesDay(local time.Time) bool {
	day, weekday := r.day.has(local.Day()), r.weekday.has(int(local.Weekday()))
	if r.eitherDay {
		return day || weekday
	}
	return day && weekday
}

// next walks forward in absolute time. Never jump past an offset change:
// both instants of a repeated local minute count, and a nonexistent minute
// never matches. Jumping by day/hour bounds work even for impossible dates.
// Ten years spans the eight-year gap between leap days around 2100.
func (r cronRule) next(after time.Time) (time.Time, error) {
	end := after.AddDate(10, 0, 0)
	// Historical UTC offsets can include seconds. Align to a local
	// minute boundary, including after any offset change.
	t := after.UTC().Truncate(time.Second).Add(time.Second)
	for t.Before(end) {
		local := t.In(r.zone)
		jump := time.Minute
		switch {
		case local.Second() != 0:
			jump = time.Duration(60-local.Second()) * time.Second
		case !r.month.has(int(local.Month())) || !r.matchesDay(local):
			jump = time.Duration((24-local.Hour())*60-local.Minute()) * time.Minute
		case !r.hour.has(local.Hour()):
			jump = time.Duration(60-local.Minute()) * time.Minute
		case r.minute.has(local.Minute()):
			return t, nil
		}
		next := t.Add(jump)
		if _, change := local.ZoneBounds(); change.After(t) && change.Before(next) {
			next = change.UTC()
		}
		t = next
	}
	return time.Time{}, invalid("cron has no occurrence in the next ten years")
}
