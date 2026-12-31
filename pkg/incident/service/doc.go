// Package service is the IncidentServiceV1 gRPC API of the apiserver.
//
// Report writes each call after the override rules, while the history creates its IncidentReports.
//
// A call gives the full state of each reason that it names; INFO incidents and dry runs name none. The steps:
//
//  1. Convert the unresolved impacts into entries. With no named reason, stop.
//
//  2. Read the Incident, or an empty one.
//
//  3. Merge each unresolved impact: its ladder stays, and at most 8 impacts are not copies.
//
//  4. Resolve each unlisted unresolved impact of a named reason. An impact with tests stays unresolved: a RESOLVED of
//     it refuses the call.
//
//  5. Drop the unresolved impacts in an entry that no rule selects, and keep the resolved impacts.
//
//  6. Create an absent Incident with the UID of its cached Node: a gone Node refuses the call.
//
//  7. Apply the field manager of each impact that steps 3 to 5 changed, with force.
//
//  8. Count the write, and keep the tokens of the changes.
//
// No check reads the Node of a stored Incident: the garbage collector deletes the Incident of a replaced Node.
//
// A refusal replies FailedPrecondition, and writes nothing. A fault of the rights of the apiserver replies Internal.
// Other errors, also a lost race, reply Unavailable.
package service
