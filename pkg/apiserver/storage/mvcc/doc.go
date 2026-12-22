// Package mvcc is a storage.Interface of k8s.io/apiserver over a Driver, behind the watch cache.
//
// The watch cache serves the clients, so the store keeps only the part of the etcd3 contract that the cache needs:
// the resourceVersion rules, the writes with preconditions, the lists with pages and one watch from a revision. It
// keeps no history, and refuses a TTL.
//
// A Driver gives each write the next revision in the same atomic step, so the revisions are dense and in commit
// order. A read of an older revision gives ErrTooOld, unless the driver has that state. The store keeps the create
// revision of each known key, so that the driver needs no read before a write.
//
// Each driver error or gap ends the watch with Expired, and the cache lists again.
//
// The store returns the errors of the storage contract with no wrap, because k8s.io/apiserver finds some by their
// type: the storage, status and registry errors, and the "request is too large" error of the driver.
//
// NewDecorator keeps each resource in a Store over a new driver, and WithWatchCache adds the watch cache. A value
// transformer is an error: the database or the volume encrypts at rest.
package mvcc
