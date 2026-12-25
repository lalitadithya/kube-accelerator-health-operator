// Package postgresql is an mvcc.Driver on PostgreSQL 14 or later.
//
// Each resource has three tables: <resource>_meta with the revision counter, <resource>_objects with the entries, and
// <resource>_events with one event for each write. A group of package groupcommit is one READ COMMITTED transaction.
// It takes the row lock of the counter first, so the groups of all replicas run in turn. Then it reads the keys,
// writes the entries and the events, notifies once and commits. The revisions are dense and in commit order.
//
// A refusal of a stored entry gets its answer at once. Under the row lock, the read sees only ended commits, and a
// commit is visible only after the synchronous standby has it. A MongoDB transaction can read data that a majority
// does not have yet, so there each answer waits for the commit.
//
// The SQL comes from a PostgreSQLStatements file. A watch reads the events after its last revision at each notification
// of its own LISTEN connection. An error ends the watch.
//
// No cancel ends a commit: a cancel ends the wait for the standby, and the commit stays local. A group uses its
// deadline and the deadline of the connection.
package postgresql
