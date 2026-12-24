// Package postgresql is an mvcc.Driver on PostgreSQL 14 or later.
//
// Each resource has three tables: <resource>_meta with the revision counter, <resource>_objects with the entries, and
// <resource>_events with one event for each write. A write is one transaction: it increments the counter, whose row
// lock holds the next write until the commit. Then it compares and swaps the entry, adds its event and notifies. Thus
// the revisions are dense and in commit order.
//
// An event holds the values before and after its write: a read of an older revision undoes the later events. Each
// driver deletes the events older than 5 minutes once a minute.
//
// A watch holds its own LISTEN connection: it reads the events after its last revision, then waits for a
// notification, with no poll. A lost connection or a missed event ends the watch, and the watch cache lists again.
//
// The drivers of a process share one Client. Its options set the TLS. With no CA file or client certificate, a
// connection uses those of ~/.postgresql: the apiserver image has none, so set the TLS flags. PostgreSQL ends the
// transaction of a frozen process after the timeout of the client.
package postgresql
