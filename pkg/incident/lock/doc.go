// Package lock gives each Incident a mutex in memory. The quarantine, drainer, logcollector, remediation and
// incident controllers take it, so that one pass at a time acts on an Incident. Else two passes can act on two cached
// versions.
//
// Four sync.Map values keep the mutex, the last written resourceVersion and two lists of waiters of each Incident.
// TryLock refuses a pass while another pass holds the mutex, or while its cached Incident is older than the last
// write or does not compare. Else the pass calls Unlock with defer.
//
// A refused pass is a waiter: TryLock records its controller, and then tries the mutex or reads the cache again, so no
// wake is lost. Unlock wakes the waiters for the unlock. The handler of WakeOnCache wakes the waiters for the write
// when the cache gets it. The wakes go through the sources of Wakes; a dropped wake leaves RequeueDelay.
//
// Remove, which the incident controller calls for a gone Incident, refuses while a pass holds the mutex. It deletes
// the entries, but leaves the removed mutex locked for Unlock. With `--controllers` set without the incident
// controller, nothing removes the entries.
//
// The lock holds in one process, which runs all the controllers.
package lock
