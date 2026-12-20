// Package requests creates the ValidationRequests of the revalidation stage, and reads their state.
//
// It ports the validation package of fault-quarantine, for one kind of request that the core fills from the Incident,
// with no template. A server-side apply creates a request, with the trigger Revalidation. The Incident controls each
// request in place of the Node: the request goes with the Incident, and a change of the request queues the Incident.
// The owner reference does not block the deletion of the Incident, so the controller needs no permission for the
// finalizers of the Incident.
//
// The phase of a request gives its state. A request with no phase is in progress: the lifecycle stage did not read it
// yet. A request that skipped the node tested nothing, so its state is Failed. A phase that the stage does not know is
// an error. A request that the Incident does not control is NotFound, and a read error is an error, not a state. A
// read goes to the API server when the cache does not have the request: the cache can lag a create of the last pass.
package requests
