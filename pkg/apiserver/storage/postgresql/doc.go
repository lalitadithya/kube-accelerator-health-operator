// Package postgresql is an mvcc.Driver on PostgreSQL 14 or later.
//
// Each resource has three tables: <resource>_meta with the revision counter, <resource>_objects with the entries, and
// <resource>_events with one event for each write. A write is one READ COMMITTED transaction: it increments the
// counter, whose row lock holds the next write until the commit. Thus the revisions are dense and in commit order.
//
// The SQL comes from a PostgreSQLStatements file. The setup prepares each statement that is not DDL.
//
// An event holds the values before and after its write. The replica with the retention lock deletes the events older
// than 5 minutes each minute, in batches that commit.
//
// A watch holds its own LISTEN connection: it reads the events after its last revision, then waits for a
// notification. A lost connection or a missed event ends the watch, and the watch cache lists again.
//
// The drivers of a process share one Client. With no TLS files, a connection uses the files of ~/.postgresql. A
// connection refuses a read-only server, and a failed connection closes the idle ones. No cancel ends a commit: a
// cancel ends the wait for a synchronous standby, and the commit stays local.
package postgresql
