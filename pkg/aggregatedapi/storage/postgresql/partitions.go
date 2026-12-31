package postgresql

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"k8s.io/utils/clock"
)

// partitions are the weekly partitions of the table of the entries of the history.
type partitions struct {
	// keyPrefix starts each key of the history: the resource prefix and a slash.
	keyPrefix string

	// namePrefix starts the name of each partition: the name of the table of the entries and an underscore.
	namePrefix string

	// quotedSchema is the quoted name of the schema of the partitions.
	quotedSchema string

	// retention is the age after which the partition of a week goes.
	retention time.Duration

	// clock gives the weeks of the partitions.
	clock clock.PassiveClock

	// ranges are the key ranges of the stored partitions after the last rotation.
	ranges atomic.Pointer[[]keyRange]
}

// weekStart returns the start of the UTC week of t: Monday at 00:00 UTC.
func weekStart(t time.Time) time.Time {
	day := t.UTC().Truncate(24 * time.Hour)
	daysAfterMonday := (int(day.Weekday()) + daysOfWeek - 1) % daysOfWeek

	return day.AddDate(0, 0, -daysAfterMonday)
}

// weekKey returns the first key of the week that starts at week: the prefix and the time part of a UUIDv7.
func (p *partitions) weekKey(week time.Time) string {
	milliseconds := week.UnixMilli()

	return fmt.Sprintf("%s%08x-%04x", p.keyPrefix, milliseconds>>16, milliseconds&0xffff)
}

// partitionName returns the name of the partition of the week that starts at week.
func (p *partitions) partitionName(week time.Time) string {
	return p.namePrefix + week.Format(partitionDateLayout)
}

// weekOf returns the start of the week of the partition with the name, or an error for a name with no week.
func (p *partitions) weekOf(name string) (time.Time, error) {
	date, found := strings.CutPrefix(name, p.namePrefix)
	if !found {
		return time.Time{}, fmt.Errorf("the partition %s has no week in its name", name)
	}

	week, err := time.Parse(partitionDateLayout, date)
	if err != nil {
		return time.Time{}, fmt.Errorf("failed to read the week of the partition %s: %w", name, err)
	}

	if !weekStart(week).Equal(week) {
		return time.Time{}, fmt.Errorf("the week of the partition %s does not start on a Monday", name)
	}

	return week, nil
}

// holds reports whether a stored partition holds key.
func (p *partitions) holds(key string) bool {
	for _, keys := range *p.ranges.Load() {
		if key >= keys.start && key < keys.end {
			return true
		}
	}

	return false
}

// keep stores the key ranges of the weeks of the stored partitions.
func (p *partitions) keep(weeks []time.Time) {
	ranges := make([]keyRange, 0, len(weeks))

	for _, week := range weeks {
		ranges = append(ranges, keyRange{
			start: p.weekKey(week),
			end:   p.weekKey(week.AddDate(0, 0, daysOfWeek)),
		})
	}

	p.ranges.Store(&ranges)
}
