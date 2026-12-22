// Package incidentlock gives each Incident a mutex in memory. The quarantine, drainer, logcollector, remediation and
// incident controllers take it, so that one pass at a time acts on an Incident.
//
// Without the mutex, two passes can act on two cached versions of one Incident, such as a release during a reboot.
//
// Two sync.Map values keep the mutex of each Incident and the resourceVersion of its last recorded write. A pass
// calls TryLock with the cached Incident. TryLock refuses the pass while another pass holds the mutex, or while the
// cached Incident is older than the last write or does not compare. A refused pass requeues after RequeueDelay; else
// it calls Unlock with defer.
//
// Record keeps the resourceVersion of each write. The incident controller calls Remove when the Incident is gone.
// Remove refuses while a pass holds the mutex, and leaves the removed mutex locked: a pass that loaded it gets a new
// mutex on its next try. Thus Unlock always finds the mutex of its pass. With `--controllers` set without the
// incident controller, nothing removes the entries.
//
// The chart runs all the controllers in one controller-manager process, its leader. The lock does not hold across
// processes.
package incidentlock
