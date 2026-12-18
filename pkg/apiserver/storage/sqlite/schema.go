package sqlite

import (
	"context"
)

// tables creates the tables of a new database. Each statement does nothing when its table or row exists.
//
//   - entries holds the entry of each key. The keys sort by their bytes: the collation BINARY.
//   - meta holds the counter of the revisions.
var tables = []string{
	`CREATE TABLE IF NOT EXISTS entries (
		key TEXT COLLATE BINARY NOT NULL PRIMARY KEY,
		value BLOB NOT NULL,
		mod_revision INTEGER NOT NULL,
		create_revision INTEGER NOT NULL
	) WITHOUT ROWID`,
	`CREATE TABLE IF NOT EXISTS meta (
		name TEXT NOT NULL PRIMARY KEY,
		value INTEGER NOT NULL
	) WITHOUT ROWID`,
	`INSERT INTO meta (name, value) VALUES ('revision', 1) ON CONFLICT (name) DO NOTHING`,
}

// createTables creates the tables when they are absent, in one transaction.
func (d *Driver) createTables(ctx context.Context) error {
	tx, err := d.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)

	for _, statement := range tables {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}

	return tx.Commit()
}
