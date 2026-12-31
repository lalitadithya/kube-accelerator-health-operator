// Package postgresql is an mvcc.Driver of the history on PostgreSQL 14 or later, with the SQL of a
// PostgreSQLStatements file.
//
// The history has three tables: <resource>_meta with the revision counter, <resource>_objects with the entries, and
// <resource>_events with one event for each create. A group of package groupcommit is one READ COMMITTED transaction.
// It takes the row lock of the counter first, so the groups of all replicas run in turn. Then it reads the keys,
// creates the entries and events, notifies once and commits. The revisions are dense and in commit order. Under the
// lock, a read sees only commits that the standby has: a refusal gets its answer at once.
//
// The UUIDv7 names of the history sort by time, so its entries have a range partition for each UTC week. Each minute,
// under the setup lock, the driver creates the partitions to two weeks ahead. It drops a partition when its newest
// entry is older than the retention. An older revision of the history needs no events.
//
// A watch reads the events after its last revision at each notification of a newer revision. After a failure, it
// listens again for up to 5 minutes. No cancel reaches a group.
package postgresql
