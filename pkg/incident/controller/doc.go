// Package controller implements the incident controller. Each pass reads one Incident, does the first of four cases
// that applies, and returns. The write of the case starts the next pass. Thus one controller does the work on an
// Incident in order, with no race.
//
//  1. The Incident is deleted: the pass removes its conditions from the Node, and then the finalizer.
//  2. A TTL rule matches: the pass deletes the Incident. Rule 1: the Node does not exist. Rule 2: a new Node with the
//     same name replaced it. Rule 3: the failures are resolved, and Quarantined is Unquarantined at the generation.
//     Rule 4: the Incident had no activity for the TTL, and its response is not paused. A read of the API server
//     confirms rule 1 or 2. The delete has preconditions on the UID and the resourceVersion of the read.
//  3. The selected entry has an open impact with validation tests, and Remediated is Succeeded at the generation. Then
//     the pass applies resolved to these impacts as the field manager incident-controller. A paused response stops it.
//  4. The conditions of the failures differ from the Node: the pass adds the finalizer first. A later pass applies one
//     condition for each type of failure as the field manager node-conditions. A paused response does not stop it.
//
// A pass with nothing to do waits for the TTL rule, for at most one hour. Only the leader runs the controller. Each
// pass sets the gauges of its node.
package controller
