// Package controller implements the incident controller. Each pass reads one Incident, does the first of five cases
// that applies, and returns. The write of the case starts the next pass. Thus one controller does the work on an
// Incident in order, with no race.
//
//  1. The Incident is deleted: the pass removes its conditions from the Node, and then the finalizer.
//  2. A TTL rule matches: the pass deletes the Incident. Rule 1: the Node does not exist. Rule 2: a new Node with the
//     same name replaced it. Rule 3: the failures are resolved, and Quarantined is Unquarantined at the generation.
//     Rule 4: the Incident had no activity for the TTL, and its response is not paused. A read of the API server
//     confirms rule 1 or 2. The delete has preconditions on the UID and the resourceVersion of the read.
//  3. The selected entry has an open impact with validation tests, and Remediated is Succeeded at the generation. Then
//     the pass applies resolved to these impacts as the field manager incident-controller. For an open copy, it
//     resolves the sources with tests of the copy, and the copy follows in case 4. A paused response stops it.
//  4. An Escalation request of a stage has no copy, or its copy has another resolved than its sources: the pass
//     applies the copies as the field manager escalation. A copy is in the node entry of the same severity, with the
//     agent of the controller. It has the entity, the reason and the tests of its first source, and the ladder of the
//     source with no device step. It is open while one of its sources is open. A paused response does not stop it.
//  5. The conditions of the failures differ from the Node: the pass adds the finalizer first. A later pass applies one
//     condition for each type of failure as the field manager node-conditions. A paused response does not stop it.
//
// A pass with nothing to do waits for the TTL rule, for at most one hour. Only the leader runs the controller. Each
// pass sets the gauges of its node. A pass holds the lock of package incidentlock. A read that gives NotFound removes
// the lock of the Incident, or requeues while another pass holds it.
package controller
