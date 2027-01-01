// Package drainrequests creates the DrainRequests of the drain stage.
//
// A drain gives the pods of the mode External to a drain plugin in the one DrainRequest of the node, drain-<node>. Each
// drain plan uses the name in turn, so a cache that lags never gives the node a second request: a create of a request
// that the cache does not have yet meets the name, and the drain waits for that request. The annotation drain-plan
// holds the hash of the plan of the request: its type, revision and devices.
//
// A drain waits for the request of the node while it is not complete, also of an older plan or Incident. A complete
// request of an older plan goes when the new plan has pods for the plugin. Then the next reconcile creates the new
// request.
//
// A request has incidentRef, the reference to its Incident in the API group that serves the Incidents, the node and
// the pods. A plugin reads the failure from the Incident. The Incident controls each request: the request goes with
// the Incident, and a change of the request queues the Incident. The owner reference does not block its deletion.
package drainrequests
