// Package requests creates the RemediationRequests of the remediation stage, and reads their state.
//
// It ports the remediation and crstatus packages of fault-remediation, for one kind of request that the core fills
// from the Incident, with no template. The condition Succeeded gives the end of a request, and Accepted False gives
// Refused.
//
// A server-side apply creates a request. The Incident controls each request: the request goes with the Incident, and
// a change of the request queues the Incident. The owner reference does not block the deletion of the Incident, so
// the controller needs no permission for its finalizers.
//
// A request is the request of a remediation only when the Incident controls it, with the target and the action of the
// decision. Any other request with the name is NotFound, and a create fails with a collision until the name is free.
// A read error that is not NotFound is an error, not a state. A read goes to the API server when the cache does not
// have the request: the cache can lag a create.
//
// Known gaps: the create reads the name before its server-side apply, so the apply can adopt a request that the read
// does not show.
package requests
