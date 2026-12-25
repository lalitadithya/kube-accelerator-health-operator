// Package mvcc is a storage.Interface of k8s.io/apiserver over a Driver.
//
// The store serves the watch cache, and the clients of a resource with no cache. It keeps no history, and refuses a
// TTL.
//
// A Driver gives each write the next revision in the same atomic step, so the revisions are dense and in commit
// order. A read of an older revision gives ErrTooOld, unless the driver has that state. A driver reads the entry that
// a write replaces in its transaction.
//
// A watch sends no initial events: from resourceVersion 0 or none, or with sendInitialEvents, it gets BadRequest. A
// selector ends a watch at an update with Expired, as each driver error or gap does.
//
// On an immutable resource, a list with a selector reads at most maxFilteredScan entries. The store returns the errors
// of the storage contract with no wrap. A corrupt object has no unsafe delete.
//
// NewDecorator keeps each resource in a Store over a new driver, and WithWatchCache adds the watch cache. Immutable
// serves the IncidentReports, which never change: no count of the rest of a list, and Stats from the estimate of the
// database. The volume encrypts at rest: a value transformer is an error.
package mvcc
