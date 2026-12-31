// Package lock gives each Incident a mutex in memory. The quarantine, drainer, logcollector and remediation controllers
// take it, so that one reconcile at a time acts on an Incident. Else two reconciles can act on two cached versions.
//
// Two sync.Map values keep the mutex and the unlock waiters of each Incident, and stage.WrittenVersions its last write.
// TryLock refuses a reconcile in three cases:
//
//   - Another reconcile holds the mutex. TryLock records the controller as a waiter and tries the mutex again, so no
//     wake is lost. The refused reconcile returns with no requeue. Unlock adds the Incident to the workqueue of each
//     waiter, through the source of Wakes, which keeps the workqueue that its Start gets.
//   - The cached Incident is older than the last write. The reconcile returns with RequeueDelay.
//   - The two versions do not compare. TryLock returns an error, and the workqueue retries with its backoff.
//
// Else the reconcile calls Unlock with defer.
//
// The handler of ForgetOnDelete deletes the entries of a deleted Incident. A held mutex stays for the next Incident
// of the node. The lock holds in one process, which runs all the controllers.
package lock
