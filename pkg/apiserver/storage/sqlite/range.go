package sqlite

import (
	"context"
	"database/sql"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// Range implements mvcc.Driver. One read transaction gives one snapshot. The range has the entries of its keys with a
// mod revision at or before the revision of the read, in key order. At the current revision, that is each entry. At an
// earlier revision R, it is exact. The driver creates only, so the entries of the creates after R have a mod revision
// after R.
func (d *Driver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	tx, err := d.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer rollback(tx)

	current, err := revision(ctx, tx)
	if err != nil {
		return nil, err
	}

	at, err := mvcc.ReadRevision(request.Revision, current, 0)
	if err != nil {
		return nil, err
	}

	// A limit of -1 has no limit in SQLite. One more row than the limit tells whether the range has more keys.
	limit := int64(-1)
	if request.Limit > 0 {
		limit = request.Limit + 1
	}

	where, args := keyRange(request.Start, request.End, at)

	entries, err := query(ctx, tx, `SELECT key, value, mod_revision, create_revision FROM entries WHERE `+where+
		` ORDER BY key LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, err
	}

	var count int64
	if request.Count {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM entries WHERE `+where, args...).Scan(
			&count); err != nil {
			return nil, err
		}
	}

	return mvcc.NewRangeResponse(request, entries, at, count), tx.Commit()
}

// keyRange returns the condition on the table entries of the keys from start to end, excluded, at a revision, and its
// arguments. An empty end selects all the keys from start.
func keyRange(start, end string, at int64) (string, []any) {
	if end == "" {
		return "key >= ? AND mod_revision <= ?", []any{start, at}
	}

	return "key >= ? AND key < ? AND mod_revision <= ?", []any{start, end, at}
}

// query returns the entries of the rows of a query.
func query(ctx context.Context, tx *sql.Tx, statement string, args ...any) ([]mvcc.Entry, error) {
	rows, err := tx.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []mvcc.Entry

	for rows.Next() {
		var e mvcc.Entry
		if err := rows.Scan(&e.Key, &e.Value, &e.ModRevision, &e.CreateRevision); err != nil {
			return nil, err
		}

		entries = append(entries, e)
	}

	return entries, rows.Err()
}
