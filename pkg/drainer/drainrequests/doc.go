// Package drainrequests creates the DrainRequests of the drain stage, and finds the request that a drain waits for.
//
// A drain gives the pods of the mode External to a drain plugin in one DrainRequest. The name of a request comes from
// the UID of the Incident and the scope of the plan. A new plan gets a new request. A drain waits for each request of
// the Incident that is not complete, also of an older plan.
//
// A request has incidentRef, the reference to its Incident in the API group that serves the Incidents, the node and
// the pods. A plugin reads the failure from the Incident. The Incident controls each request: the request goes with
// the Incident, and a change of the request queues the Incident. The owner reference does not block its deletion. A
// create of a request that exists, and that the cache does not have yet, returns the request: the drain waits for it.
package drainrequests
