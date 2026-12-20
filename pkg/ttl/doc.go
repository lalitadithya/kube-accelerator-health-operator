// Package ttl implements the TTL controller, which deletes an Incident when one of four rules matches.
//
// The rules, in order:
//
//  1. The Node with the name of the Incident does not exist.
//  2. A new Node with the same name replaced the Node of the Incident.
//  3. The reporters resolved all the failures, and the quarantine stage lifted its quarantine.
//  4. The Incident is older than the TTL, whatever its status says.
//
// The delete is the exit of the one-way flow from the Incident to the cluster. Only this controller ends an Incident
// after a change of the cluster. The node condition controller undoes its changes before it removes its finalizer.
// The quarantine stage does nothing for a deleted Incident, so a quarantine that holds stays on the Node. The garbage
// collector deletes the requests of the Incident.
//
// Rule 3 acts only when the condition Quarantined is Unquarantined at the generation of the Incident.
//
// The cache can lag, so a read of the API server confirms rule 1 or 2. The delete has preconditions on the UID and
// the resourceVersion of the read, so it never deletes a newer version.
//
// Only the leader runs the controller and serves the gauges of the Incidents.
package ttl
