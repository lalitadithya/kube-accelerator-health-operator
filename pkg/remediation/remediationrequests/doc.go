// Package remediationrequests creates the RemediationRequests of the remediation stage, and reads their state.
//
// It has one kind of request, which the core fills from the Incident, with no template. The condition Succeeded gives
// the end of a request, and Accepted False gives Refused.
//
// A create makes a request with incidentRef, the reference to its Incident in the API group that serves the Incidents.
// The Incident controls each request: the request goes with the Incident, and a change of the request queues the
// Incident. The owner reference does not block the deletion of the Incident, so the controller needs no permission for
// its finalizers.
//
// A create of a request that exists, and that the cache does not have yet, returns the request. Thus the stage waits
// for it, as after a create.
package remediationrequests
