// Package sqlite is a driver of the storage layer mvcc on a SQLite database file. The pure Go driver
// modernc.org/sqlite needs no cgo. One process owns a database: one connection writes, and a small pool reads. The
// database uses the WAL mode, so a read does not wait for the writer.
//
// The driver serves the IncidentReports, which have no update, no delete and no watch. Thus it creates only. A read
// at an earlier revision is exact, because only creates came after it. The driver is not a Watcher, so the layer
// refuses each watch.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"

	"k8s.io/apiserver/pkg/registry/generic"

	// The package registers the database/sql driver "sqlite".
	_ "modernc.org/sqlite"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

const (
	// busyTimeout is the time in milliseconds that a connection waits for a lock. modernc.org/sqlite has no default,
	// so with no timeout each lock conflict fails at once.
	busyTimeout = 10000

	// readers is the number of the read connections.
	readers = 4

	// journalSizeLimit is the size in bytes of the WAL file that SQLite keeps after a checkpoint.
	journalSizeLimit = 64 << 20
)

// errCreateOnly is the error of an update and of a delete.
var errCreateOnly = errors.New("the SQLite driver is create-only: it does not update or delete an entry")

// Driver is an mvcc.Driver on SQLite.
type Driver struct {
	// writer has one connection: SQLite has one writer for each database. Its transactions start with BEGIN
	// IMMEDIATE, so a write never waits for a lock after its first read.
	writer *sql.DB

	// reader reads the database: the WAL mode lets it read at the same time as the writer.
	reader *sql.DB
}

var _ mvcc.Driver = &Driver{}

// NewDecorator returns a generic.StorageDecorator that keeps a resource of a registry in the SQLite database at path.
// A database holds one resource, so two registries must have two paths.
func NewDecorator(path string) generic.StorageDecorator {
	return mvcc.NewDecorator(func() (mvcc.Driver, error) { return Open(context.Background(), path) })
}

// Open opens the database file at path, and creates its tables when they are absent. The settings of SQLite are in
// the names of the connections: a pragma that a statement sets applies to one connection of a pool only.
func Open(ctx context.Context, path string) (*Driver, error) {
	if path == "" {
		return nil, errors.New("the SQLite database needs the path of a file")
	}

	d := &Driver{}

	err := d.open(ctx, path)
	if err == nil {
		err = d.createTables(ctx)
	}

	if err != nil {
		return nil, errors.Join(fmt.Errorf("failed to open the SQLite database %q: %w", path, err), d.Close())
	}

	return d, nil
}

// open opens the connections of the database at path.
func (d *Driver) open(ctx context.Context, path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}

	name := (&url.URL{Scheme: "file", Path: abs}).String()
	common := "_busy_timeout=" + strconv.Itoa(busyTimeout) + "&_pragma=temp_store(MEMORY)"

	// The writer opens first, so that it creates the file and turns on the WAL mode once.
	if d.writer, err = pool(name+"?_txlock=immediate&_journal_mode=WAL&_synchronous=NORMAL&"+common+
		"&_pragma=journal_size_limit("+strconv.Itoa(journalSizeLimit)+")", 1); err != nil {
		return err
	}

	if err := d.writer.PingContext(ctx); err != nil {
		return err
	}

	d.reader, err = pool(name+"?_query_only=1&"+common, readers)

	return err
}

// pool opens a pool of connections that keeps its connections open.
func pool(name string, connections int) (*sql.DB, error) {
	db, err := sql.Open("sqlite", name)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(connections)
	db.SetMaxIdleConns(connections)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	return db, nil
}

// Close implements mvcc.Driver.
func (d *Driver) Close() error {
	var errs []error

	if d.reader != nil {
		errs = append(errs, d.reader.Close())
	}

	if d.writer != nil {
		errs = append(errs, d.writer.Close())
	}

	return errors.Join(errs...)
}

// Get implements mvcc.Driver.
func (d *Driver) Get(ctx context.Context, key string) (*mvcc.Entry, int64, error) {
	var (
		revision          int64
		value             []byte
		modified, created sql.NullInt64
	)

	if err := d.reader.QueryRowContext(ctx, `SELECT m.value, e.value, e.mod_revision, e.create_revision
		FROM meta AS m LEFT JOIN entries AS e ON e.key = ? WHERE m.name = 'revision'`, key).Scan(&revision, &value,
		&modified, &created); err != nil {
		return nil, 0, err
	}

	if !modified.Valid {
		return nil, revision, nil
	}

	return &mvcc.Entry{Key: key, Value: value, ModRevision: modified.Int64, CreateRevision: created.Int64}, revision,
		nil
}

// Revision implements mvcc.Driver.
func (d *Driver) Revision(ctx context.Context) (int64, error) {
	return revision(ctx, d.reader)
}

// querier is a database or a transaction.
type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// revision reads the current revision.
func revision(ctx context.Context, q querier) (int64, error) {
	var current int64

	err := q.QueryRowContext(ctx, `SELECT value FROM meta WHERE name = 'revision'`).Scan(&current)

	return current, err
}

// Write implements mvcc.Driver. It creates only: an update or a delete fails with errCreateOnly, and changes nothing.
// One transaction bumps the counter and adds the entry. A key that has an entry rolls all of it back, so it takes no
// revision.
func (d *Driver) Write(ctx context.Context, key string, value []byte, expected int64) (int64, error) {
	if expected != 0 {
		return 0, errCreateOnly
	}

	if value == nil {
		return 0, errors.New("a create needs a value")
	}

	tx, err := d.writer.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer rollback(tx)

	var revision int64
	if err := tx.QueryRowContext(ctx,
		`UPDATE meta SET value = value + 1 WHERE name = 'revision' RETURNING value`).Scan(&revision); err != nil {
		return 0, err
	}

	var created int64

	err = tx.QueryRowContext(ctx, `INSERT INTO entries (key, value, mod_revision, create_revision)
		VALUES (?, ?, ?, ?) ON CONFLICT (key) DO NOTHING RETURNING create_revision`, key, value, revision,
		revision).Scan(&created)

	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, mvcc.ErrConflict
	case err != nil:
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}

	return revision, nil
}

// rollback ends a transaction that did not commit. After a commit it does nothing.
func rollback(tx *sql.Tx) {
	_ = tx.Rollback()
}
