// Package mongodb is an mvcc.Driver on MongoDB 8.0 or later replica sets. Connect refuses a standalone server.
//
// <resource>_meta holds the revision counter, and <resource>_objects the current entry of each key. A groupcommit group
// is one transaction: a find of its keys, one increment and a bulk write. The revisions stay dense, in commit order.
// Reads may lack a majority until the commit, so each result waits for it. A delete first writes a tombstone, whose
// change event has the last value. Thus the find reads values only for a group with a delete.
//
// The driver reads an older revision only at a cluster time of exactly its state: a slot at a group edge. A recorder
// writes the slots after each commit, outside the transactions. A read inside a group gets ErrTooOld. The history
// never changes, so an older history revision is the entries of the newest snapshot up to that revision.
//
// A watch is a change stream from a known cluster time, else a slot. A new cursor must send the next revision. The
// stream drops the history TTL deletes.
//
// The drivers of a process share one Connect client: majority reads and writes on the primary.
package mongodb
