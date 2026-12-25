// Package mongodb is an mvcc.Driver on a replica set of MongoDB 8.0 or later.
//
// Each resource has a revision counter in <resource>_meta, and the current entry of each key in <resource>_objects.
// A group of package groupcommit is one transaction: a find of its keys, an increment of the counter, a bulk write.
// The revisions stay dense and in commit order. Until the commit, a majority may not hold the reads, so each result
// waits for it. A delete writes a tombstone first: its change event has the last value.
//
// The driver reads an older revision only at a cluster time of exactly its state, from counter slots at the edges of
// the groups. A read inside a group gets mvcc.ErrTooOld. The history never changes: an older revision of it is the
// entries that the newest snapshot keeps up to that revision.
//
// A watch is a change stream from a known cluster time, else a slot. A new cursor of the stream must send the next
// revision. A TTL index deletes the old entries of the history, and the change stream drops these deletes.
//
// The drivers of a process share one client of Connect: majority reads and writes on the primary.
package mongodb
