// Package remediationrequests creates the RemediationRequests of the remediation stage, and reads their state.
//
// It ports the remediation and crstatus packages of fault-remediation, for one kind of request that the core fills
// from the Incident, with no template. The condition Succeeded gives the end of a request, and Accepted False gives
// Refused.
//
// A create makes a request. The Incident controls each request: the request goes with the Incident, and a change of
// the request queues the Incident. The owner reference does not block the deletion of the Incident, so the controller
// needs no permission for its finalizers.
//
// A create reads the cache first, and adopts the request of the Incident with the name. A create fails while another
// object controls the name: the Incident of another node gives ErrOtherOwner. A create of a request that the cache
// does not have yet finds it, and the pass tries again.
package remediationrequests
