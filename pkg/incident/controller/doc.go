// Package controller implements the incident controller. Each pass does the first case that applies to one Incident,
// and its one write starts the next pass, so the cases run in order.
//
//  1. The Incident is deleted: remove its conditions, then its state label, then the finalizer.
//  2. A TTL rule matches: delete the Incident.
//  3. Remediated is Succeeded: resolve the open impacts with validation tests.
//  4. A copy differs from its Escalation requests at their current counts: apply the copies.
//  5. The conditions of the entry types on the Node differ: apply the finalizer, then the conditions.
//  6. The state label of the Node differs: apply or remove it.
//
// Cases 5 and 6 need their flags, off by default. With both off, the controller reads and writes no Node, and adds no
// finalizer. The finalizer waits for the first impact: the incident service creates an empty Incident first. A pause
// stops case 3 and the TTL rule of no activity. The garbage collector deletes the Incident of a deleted or replaced
// Node.
//
// The state comes from the latest stage condition at the generation of Quarantined: Remediated, LogCollected, Drained,
// else `quarantined`. Quarantined not True gives no label. The label follows the conditions: no transition checks.
package controller
