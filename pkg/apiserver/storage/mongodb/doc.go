// Package mongodb is an mvcc.Driver on a replica set of MongoDB 8.0 or later.
//
// The user of the apiserver needs the role readWrite, with the action changeStream. The chart has no MongoDB server,
// because the server is under the SSPL.
//
// Each resource has a revision counter in <resource>_meta, and the current entry of each key in <resource>_objects.
// Each write is one transaction: it increments the counter, then compares and swaps the entry. Thus the revisions are
// dense and in commit order across the replicas. A delete first writes a tombstone, so its change event has the last
// value.
//
// The driver keeps no history: it reads an older revision only at a cluster time of exactly its state. Counter slots
// share the cluster times of the last 1024 revisions across the replicas. With no time, a read fails with
// mvcc.ErrTooOld.
//
// A watch is a change stream from a known cluster time, with no resume token: after an error, the watch cache lists
// again.
//
// The drivers of a process share one client of Connect, with majority reads and writes on the primary, within
// --mongodb-timeout. Connect takes the TLS of NewTLSConfig: a CA file, and a reloaded client certificate for the X.509
// authentication.
package mongodb
