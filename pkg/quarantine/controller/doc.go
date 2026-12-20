// Package controller is the controller of the quarantine stage: it quarantines the nodes of the open Incidents, so
// that the nodes get no new workloads.
//
// It ports fault-quarantine of NVSentinel, but the Incident status is the source of truth, not the Node annotations.
// A pass applies again each recorded part that the Node lacks (a repair).
//
// A pass skips step 3 of package stage for a fast response. Step 4 changes the Node, and step 5 then records the
// decision with the condition Quarantined. Thus a record never names a quarantine that the Node lacks.
//
// The rule with the highest priority that matches an open failure decides the quarantine alone. The release of a
// resolved Incident waits for the condition Revalidated: Succeeded and Skipped release the node, and Failed holds it.
// The release keeps a cordon and a taint that the node had before (PreExisting).
//
// A finalizer keeps a deleted Incident until the stage lifts its quarantine. The circuit breakers stop a quarantine,
// its growth and its release, but never a repair or the release of a deleted Incident.
//
// Known gaps: a stop between the Node update and the record makes the cordon and the taint PreExisting.
package controller
