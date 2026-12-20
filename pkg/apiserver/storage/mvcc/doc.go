// Package mvcc is a storage.Interface of k8s.io/apiserver over a Driver, behind the watch cache.
//
// The watch cache serves the clients, so the store keeps only the part of the etcd3 contract that the cache needs:
// the resourceVersion rules, the writes with preconditions, the lists with pages and one watch from a revision. The
// store keeps no history, and it refuses a TTL.
//
// A Driver gives each write the next revision in the same atomic step, so the revisions are dense and in commit
// order. A read of an older revision gives ErrTooOld, unless the driver still has exactly that state. The store keeps
// the create revision of each known key, so that the driver needs no read before a write.
//
// The watch ends with Expired at each error of the driver and at each gap in the revisions. The cache then lists
// again.
//
// The store refuses the unsafe delete of a corrupt object with 405 and the fix: repair or remove the document.
//
// NewDecorator keeps each resource in a Store over a new driver, and WithWatchCache adds the watch cache. A value
// transformer is an error: encryption at rest is a feature of the database or of the volume.
package mvcc
