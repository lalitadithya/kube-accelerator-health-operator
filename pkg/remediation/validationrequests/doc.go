// Package validationrequests creates the ValidationRequests of the remediation stage, and reads their state.
//
// It has one kind of request, which the core fills from the Incident, with no template. A create makes a request, with
// the trigger Revalidation, one target and incidentRef: the target is the node, or a device of the node. The Incident
// controls each request: the request goes with the Incident, and a change of the request queues the Incident. The
// owner reference does not block the deletion of the Incident.
//
// The phase of a request gives its state. A request with no phase is in progress: the validation controller did not
// read it yet. A request that skipped its node, or a test that needs more nodes, did not test the entity, so its state
// is Failed. A create of a request that exists, and that the cache does not have yet, returns the request: the stage
// waits for it.
package validationrequests
