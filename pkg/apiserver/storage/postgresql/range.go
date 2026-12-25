package postgresql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Range implements mvcc.Driver in one read-only transaction with the isolation REPEATABLE READ: one snapshot.
func (d *Driver) Range(ctx context.Context, request mvcc.RangeRequest) (response *mvcc.RangeResponse, err error) {
	ctx, span := tracing.Start(
		ctx,
		"postgresql.range",
		resourceAttribute.String(d.resource),
		revisionAttribute.Int64(request.Revision),
	)
	defer tracing.End(span, &err)

	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	snapshot := &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	}

	tx, err := d.client.db.BeginTx(ctx, snapshot)
	if err != nil {
		return nil, fmt.Errorf("failed to begin the snapshot of the range: %w", err)
	}

	response, err = d.snapshotRange(ctx, tx, request)
	if err != nil {
		rollback(tx)

		return nil, fmt.Errorf("failed to read the range: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to end the snapshot of the range: %w", err)
	}

	mvcc.RecordRevision(d.resource, response.Revision)

	return response, nil
}

// snapshotRange reads the revision of the request, then the entries and their count at it, in the snapshot of tx.
func (d *Driver) snapshotRange(
	ctx context.Context,
	tx *sql.Tx,
	request mvcc.RangeRequest,
) (*mvcc.RangeResponse, error) {
	var (
		current     int64
		oldestEvent sql.NullInt64
	)

	if err := tx.QueryRowContext(ctx, d.statements.ReadRevisions).Scan(&current, &oldestEvent); err != nil {
		return nil, fmt.Errorf("failed to read the current revision: %w", err)
	}

	revision, err := revisionOfRead(request.Revision, current, oldestEvent, d.partitions != nil)
	if err != nil {
		return nil, fmt.Errorf("failed to check the revision %d: %w", request.Revision, err)
	}

	start := []byte(request.Start)

	var end []byte
	if request.End != "" {
		end = []byte(request.End)
	}

	entries, err := d.readEntries(ctx, tx, start, end, revision, pageLimit(request.Limit))
	if err != nil {
		return nil, err
	}

	var count int64

	if request.Count {
		if err := tx.QueryRowContext(ctx, d.statements.CountRange, start, end, revision).Scan(&count); err != nil {
			return nil, fmt.Errorf("failed to count the entries: %w", err)
		}
	}

	return mvcc.NewRangeResponse(request, entries, revision, count), nil
}

// revisionOfRead returns the revision of a read at requested, or current for 0, while the later events or history stay.
func revisionOfRead(requested, current int64, oldestEvent sql.NullInt64, history bool) (int64, error) {
	laterEventsKept := oldestEvent.Valid && oldestEvent.Int64 <= requested+1

	switch {
	case requested == 0:
		return current, nil
	case requested > current:
		return 0, mvcc.ErrFutureRevision
	case requested == current || laterEventsKept || history:
		return requested, nil
	default:
		return 0, fmt.Errorf("%w: the events after the revision %d are deleted", mvcc.ErrTooOld, requested)
	}
}

// readEntries reads the entries from start to end, or with no end for nil, at revision: at most limit, or all for 0.
func (d *Driver) readEntries(
	ctx context.Context,
	tx *sql.Tx,
	start []byte,
	end []byte,
	revision int64,
	limit int64,
) ([]mvcc.Entry, error) {
	limitOrAll := sql.NullInt64{
		Int64: limit,
		Valid: limit > 0,
	}

	rows, err := tx.QueryContext(ctx, d.statements.ReadRange, start, end, revision, limitOrAll)
	if err != nil {
		return nil, fmt.Errorf("failed to read the entries: %w", err)
	}
	defer rows.Close()

	var entries []mvcc.Entry

	for rows.Next() {
		var (
			key   []byte
			value []byte
			entry mvcc.Entry
		)

		if err := rows.Scan(&key, &value, &entry.ModRevision, &entry.CreateRevision); err != nil {
			return nil, fmt.Errorf("failed to read an entry: %w", err)
		}

		entry.Key = string(key)
		entry.Value = nonNil(value)
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the entries: %w", err)
	}

	return entries, nil
}

// pageLimit returns the limit of the read of a page: one entry more than limit tells whether the range has more keys.
func pageLimit(limit int64) int64 {
	if limit > 0 {
		return limit + 1
	}

	return 0
}
