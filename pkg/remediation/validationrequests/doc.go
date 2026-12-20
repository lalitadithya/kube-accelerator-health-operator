// Package validationrequests creates the ValidationRequests of the remediation stage, and reads their state.
//
// It ports the validation package of fault-quarantine, for one kind of request that the core fills from the Incident,
// with no template. A server-side apply creates a request, with the trigger Revalidation and one target: the node, or
// a device of the node. The Incident controls each request: the request goes with the Incident, and a change of the
// request queues the Incident. The owner reference does not block the deletion of the Incident.
//
// The phase of a request gives its state. A request with no phase is in progress: the lifecycle stage did not read it
// yet. A request that skipped its node tested nothing, so its state is Failed. A phase that the stage does not know is
// an error. The reads come from the cache. A request with the name that another object controls is an error.
package validationrequests
