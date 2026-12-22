// Package validation checks the IncidentReports and the writes of the spec of an Incident.
//
// The apiserver checks each report that it serves. It has no admission, so its storage does all the checks. The
// incident service checks each report before its create, also for the custom resource.
//
// A report needs the node, the agent, a PascalCase reason and the status. The lists are optional, but each item of a
// list must be complete. At most one of id, name and label identifies an entity, as in the oneof of the incident gRPC
// API. A measurement is a google.protobuf.Any in its JSON form: a JSON object with a @type.
//
// The limits keep the spec of a report below about 75 KiB. The lengths are in bytes. The agent is a field manager, so
// it has at most 128 bytes.
//
// Three writers change the spec of an Incident. The API server creates it with the Node and adds the faults: the lists
// only grow. The entity and the reason, agent/Reason, are the key of an impact in its entry, and its ladder cannot
// change. A user changes only responsePaused. The incident controller sets only resolved to true, on the impacts with
// autoResolveOnValidation.
package validation
