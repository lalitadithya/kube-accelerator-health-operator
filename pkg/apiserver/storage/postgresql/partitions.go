package postgresql

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
)

// The weekly partitions of the history.
const (
	// partitionsAhead is the time after now that the partitions cover, also for the clock skew of the replicas.
	partitionsAhead = 14 * 24 * time.Hour

	// daysOfWeek is the length of the week of a partition, in days.
	daysOfWeek = 7

	// partitionDateLayout is the format of the first day of the week of a partition, at the end of its name.
	partitionDateLayout = "20060102"

	// partitionLockTimeout is the longest wait of a create or a drop of a partition for the lock of the table.
	partitionLockTimeout = 2 * time.Second
)

// History is the resource of the history, whose entries the driver keeps in a range partition for each UTC week.
type History struct {
	// Resource is the resource of the history, whose names are UUIDv7s.
	Resource schema.GroupResource

	// Retention is the age after which the partition of a week goes: the age of its newest entry.
	Retention time.Duration

	// Clock gives the weeks of the partitions.
	Clock clock.PassiveClock
}

// keyRange is the range of the keys of a partition.
type keyRange struct {
	// start is the first key of the partition.
	start string

	// end is the first key after the partition.
	end string
}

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

// rotatePartitions creates the absent partitions of the next weeks and drops the expired ones in one transaction.
func (d *Driver) rotatePartitions(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	conn, tx, err := d.client.begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin the rotation of the partitions: %w", err)
	}
	defer release(conn)

	now := d.partitions.clock.Now()

	weeks, created, dropped, err := d.rotateLockedPartitions(ctx, tx, now)
	if err != nil {
		rollback(tx)

		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit the rotation of the partitions: %w", err)
	}

	d.partitions.keep(weeks)
	partitionsCreated.WithLabelValues(d.resource).Add(float64(created))
	partitionsDropped.WithLabelValues(d.resource).Add(float64(dropped))
	oldestPartitionAge.WithLabelValues(d.resource).Set(now.Sub(weeks[0]).Seconds())

	if created > 0 || dropped > 0 {
		klog.V(2).InfoS("Rotated the weekly partitions of the history",
			"resource", d.resource,
			"created", created,
			"dropped", dropped,
			"oldestWeek", weeks[0].Format(time.DateOnly))
	}

	return nil
}

// rotateLockedPartitions rotates the partitions in tx under setupLock, and returns the kept weeks and the changes.
func (d *Driver) rotateLockedPartitions(
	ctx context.Context,
	tx *sql.Tx,
	now time.Time,
) (kept []time.Time, created int, dropped int, err error) {
	if _, err := tx.ExecContext(ctx, d.statements.SetupLock, setupLock); err != nil {
		return nil, 0, 0, fmt.Errorf("failed to take the lock of the setup: %w", err)
	}

	lockTimeout := fmt.Sprintf("%dms", partitionLockTimeout.Milliseconds())
	if _, err := tx.ExecContext(ctx, d.statements.SetLockTimeout, lockTimeout); err != nil {
		return nil, 0, 0, fmt.Errorf("failed to set the lock timeout of the rotation: %w", err)
	}

	stored, err := d.storedWeeks(ctx, tx)
	if err != nil {
		return nil, 0, 0, err
	}

	expiry := now.Add(-d.partitions.retention)
	kept = make([]time.Time, 0, len(stored))

	for _, week := range stored {
		expired := !week.AddDate(0, 0, daysOfWeek).After(expiry)
		if !expired {
			kept = append(kept, week)

			continue
		}

		if _, err := tx.ExecContext(ctx, d.partitionStatement(d.statements.DropPartition, week)); err != nil {
			return nil, 0, 0, fmt.Errorf("failed to drop the partition %s: %w", d.partitions.partitionName(week), err)
		}

		dropped++
	}

	for week := weekStart(now); !week.After(now.Add(partitionsAhead)); week = week.AddDate(0, 0, daysOfWeek) {
		if slices.ContainsFunc(stored, week.Equal) {
			continue
		}

		if _, err := tx.ExecContext(ctx, d.partitionStatement(d.statements.CreatePartition, week)); err != nil {
			return nil, 0, 0, fmt.Errorf("failed to create the partition %s: %w", d.partitions.partitionName(week), err)
		}

		created++

		kept = append(kept, week)
	}

	slices.SortFunc(kept, time.Time.Compare)

	return kept, created, dropped, nil
}

// storedWeeks reads the weeks of the stored partitions of the history in tx.
func (d *Driver) storedWeeks(ctx context.Context, tx *sql.Tx) ([]time.Time, error) {
	rows, err := tx.QueryContext(ctx, d.statements.ReadPartitions, d.objects)
	if err != nil {
		return nil, fmt.Errorf("failed to read the partitions: %w", err)
	}
	defer rows.Close()

	var weeks []time.Time

	for rows.Next() {
		var name string

		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("failed to read a partition: %w", err)
		}

		week, err := d.partitions.weekOf(name)
		if err != nil {
			return nil, err
		}

		weeks = append(weeks, week)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the partitions: %w", err)
	}

	return weeks, nil
}

// partitionStatement returns statement with the quoted name and the key range of the partition of week in braces.
func (d *Driver) partitionStatement(statement string, week time.Time) string {
	names := strings.NewReplacer(
		"{partition}",
		d.partitions.quotedSchema+"."+pq.QuoteIdentifier(d.partitions.partitionName(week)),
		"{start}",
		hex.EncodeToString([]byte(d.partitions.weekKey(week))),
		"{end}",
		hex.EncodeToString([]byte(d.partitions.weekKey(week.AddDate(0, 0, daysOfWeek)))),
	)

	return names.Replace(statement)
}
