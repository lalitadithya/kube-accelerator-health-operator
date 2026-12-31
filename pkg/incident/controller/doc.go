// Package controller implements the incident controller. It takes no lock: its writes carry the UID and the
// resourceVersion that it read, so a stale cache gets a conflict.
//
// plan returns the first action that applies to one Incident, and apply does it with one write:
//
//  1. Reap: the Incident has no impact at one minute, or it is resolved and unquarantined, or it had no activity for
//     the TTL. The delete has UID and resourceVersion preconditions.
//  2. Resolve: Remediated is Succeeded at the generation. Mark resolved the unresolved impacts with validation tests.
//  3. Escalate: a copy differs from its Escalation request at its current revision. Apply the copies.
//
// With no action, the reconcile requeues at the wait of the TTL rule. A pause stops Resolve and the TTL rule of no
// activity. The garbage collector deletes the Incident of a deleted or replaced Node.
//
// At the end of each reconcile, the gauges of the node come from the read Incident, and a gone Incident deletes them.
// The state is the latest stage condition at the generation of Quarantined: Remediated, LogCollected, Drained, else
// `quarantined`. With Quarantined not True, the node has no state.
package controller
