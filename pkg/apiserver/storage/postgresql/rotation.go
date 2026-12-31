package postgresql

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lib/pq"
	"k8s.io/klog/v2"
)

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
