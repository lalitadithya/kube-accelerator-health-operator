// Package mvcc is a storage.Interface of k8s.io/apiserver over a Driver.
//
// The store serves the watch cache, and the clients of a resource with no cache: the resourceVersion rules, the writes
// with preconditions, the lists with pages and the watches. It keeps no history, and refuses a TTL.
//
// A Driver gives each write the next revision in the same atomic step, so the revisions are dense and in commit
// order. A read of an older revision gives ErrTooOld, unless the driver has that state. The store keeps the create
// revisions of its writes, reads and cache watch: a write needs no read.
//
// A watch sends no initial events: from resourceVersion 0 or none, or with sendInitialEvents, it gets BadRequest. A
// selector ends a watch at an update with Expired, as each driver error or gap does.
//
// The store returns the errors of the storage contract with no wrap: k8s.io/apiserver finds some by their type. A
// corrupt object has no unsafe delete: repair or remove its document, then delete it again.
//
// NewDecorator keeps each resource in a Store over a new driver, and WithWatchCache adds the watch cache. A value
// transformer is an error: the database or the volume encrypts at rest.
package mvcc
