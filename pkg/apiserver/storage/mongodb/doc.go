// Package mongodb is an mvcc.Driver on a replica set of MongoDB 8.0 or later.
//
// The user needs the role readWrite, with the action changeStream. The chart has no MongoDB server: its license is
// the SSPL.
//
// Each resource has a revision counter in <resource>_meta, and the current entry of each key in <resource>_objects.
// A group of package groupcommit is one transaction: a find of its keys, an increment of the counter, a bulk write. A
// transient error runs it again. The revisions stay dense and in commit order. Until the commit, a majority may not
// hold the reads, so each result waits for it. A delete writes a tombstone first: its change event has the last value.
//
// The driver keeps no history: it reads an older revision only at a cluster time of exactly its state. Counter slots
// share these times for the edges of the groups. A read inside a group gets mvcc.ErrTooOld.
//
// A watch is a change stream with no resume token, from a known cluster time, else a slot: after an error, the client
// lists again.
//
// The drivers of a process share one client of Connect: majority reads and writes on the primary, within
// --mongodb-timeout.
package mongodb
