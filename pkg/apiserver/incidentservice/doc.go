// Package incidentservice is the IncidentServiceV1 gRPC API of the apiserver.
//
// Report accepts only node and device faults, and a CRITICAL or WARNING incident needs a recovery action. Else the full
// batch is InvalidArgument. Then two paths take the batch at the same time.
//
// The incident path writes the Incident of each node, and gives the reply. A failed write is Unavailable, and the
// plugin sends the batch again: a second write of an incident changes nothing.
//
// On the incident path, the safeguards drop the incidents that the pipeline would not act on: each INFO and dry-run
// incident, and an open incident that no rule of the PipelinePolicies can select. They also drop an incident whose
// policies all have a TRIPPED circuit breaker. They never drop another RESOLVED incident: a dropped end would keep a
// node in quarantine.
//
// The report path keeps the history: with the history on, each incident gets an IncidentReport with a new UUID name,
// also at each resend. After the write of an Incident, the reply stops the report path. Else the reply waits for the
// reports, so a dropped or unchanged incident always gets its report. A failed report does not fail the reply.
package incidentservice
