// Package mongodb is an mvcc.Driver on a replica set of MongoDB 8.0 or later.
//
// Each resource has a revision counter in <resource>_meta, and the current entry of each key in <resource>_objects.
// A group of package groupcommit is one transaction: a find of its keys, one increment, and a bulk write.
// The revisions stay dense, in commit order. Until the commit, a majority may not hold the reads, so each result
// waits for it. A delete writes a tombstone first: its change event has the last value. Thus the find reads the values
// only for a group with a delete.
//
// The driver reads an older revision only at a cluster time of exactly its state: a slot at a group edge. A recorder
// writes the slots after each commit, outside the transactions. A read inside a group gets mvcc.ErrTooOld. The
// history never changes: an older revision of it is the entries that the newest snapshot keeps up to that revision.
//
// A watch is a change stream from a known cluster time, else a slot. A new cursor of the stream must send the next
// revision. The change stream drops the TTL deletes of the history.
//
// The drivers of a process share one client of Connect: majority reads and writes on the primary.
package mongodb
