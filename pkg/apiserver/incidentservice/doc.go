// Package incidentservice is the IncidentServiceV1 gRPC API of the apiserver.
//
// Report accepts node and device faults with an agent. A CRITICAL or WARNING incident needs a recovery action. Else the
// full batch is InvalidArgument. Then two paths take the batch at the same time.
//
// The incident path writes the Incident of each node, and gives the reply. An incident goes to the entry of its type.
// The same entity, reason and agent is the same impact. The RESOLVED reports of a call apply first, then the others.
// A new ladder resolves the impact and appends one. A refused Incident is FailedPrecondition. A failed write is
// Unavailable.
//
// A monitor that resolves a reason sends, in the same call, each fault of that reason that is still open on the node.
// A node entry keeps no device: its impact resolves only when no incident of the call with its reason and agent is
// open.
//
// The safeguards drop each INFO and dry-run incident, and an open incident that no rule with a closed circuit breaker
// can select. They never drop another RESOLVED incident.
//
// With the history on, the report path gives each incident an IncidentReport. A failed report does not fail the reply.
package incidentservice
