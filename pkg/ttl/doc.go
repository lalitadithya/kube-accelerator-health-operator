// Package ttl implements the TTL controller, which deletes an Incident when one of four rules matches.
//
// The rules, in order:
//
//  1. The Node of the nodeMeta of the Incident does not exist.
//  2. That Node has another UID: a new Node with the same name replaced it.
//  3. The reporters resolved all the failures, and the quarantine stage lifted its quarantine.
//  4. The Incident had no activity for the TTL, and its response is not paused. The last activity is the newest
//     lastTransitionTime of the conditions of the stages, else the creation time.
//
// The delete is the exit of the one-way flow from the Incident to the cluster. A quarantine that holds stays on the
// Node. The garbage collector deletes the requests of the Incident.
//
// Rule 3 acts only when the condition Quarantined is Unquarantined at the generation of the Incident.
//
// The cache can lag, so a read of the API server confirms rule 1 or 2. The delete has preconditions on the UID and
// the resourceVersion of the read, so it never deletes a newer version.
//
// Only the leader runs the controller. Each pass sets the gauges of its node: the start of a drain that runs, and the
// creation of an Incident with an open failure.
package ttl
