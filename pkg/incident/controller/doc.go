// Package controller implements the incident controller. Each pass does the first case that applies to one Incident,
// and its one write starts the next pass, so the cases run in order.
//
//  1. The Incident is deleted: remove its conditions, then its state label, then the finalizer.
//  2. A TTL rule matches: delete the Incident.
//  3. Remediated is Succeeded: resolve the open impacts with validation tests.
//  4. An Escalation request has no current copy: apply the copies.
//  5. The conditions of the entry types on the Node differ: apply the finalizer, then the conditions.
//  6. The state label of the Node differs: apply or remove it.
//
// A pause stops case 3 and the TTL rule of no activity. The garbage collector deletes the Incident of a deleted or
// replaced Node, its owner.
//
// The state comes from the stage conditions at the generation of Quarantined, latest first. The quarantine keeps that
// generation while it holds a node. Remediated, with its validation, gives `remediating`, `remediation-succeeded` or
// `remediation-failed`. LogCollected gives `log-collecting` or `log-collection-succeeded`. Drained gives `draining`,
// `drain-succeeded` or `drain-failed`. Else it is `quarantined`, and Quarantined not True gives no label. The label
// follows the conditions: no transition checks. Rarely, it shows an earlier stage while the remediation ends older
// steps.
package controller
