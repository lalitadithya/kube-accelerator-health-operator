// Package validation checks the IncidentReports and the writes of the spec of an Incident.
//
// The apiserver checks each report that it serves. It has no admission, so its storage does all the checks. The
// incident service checks each report before its create, also for the custom resource.
//
// A report needs the agent, the status and the scope of the impact. The lists are optional, but each item of a list
// must be complete. At most one of id, name and label identifies the entity, as in the oneof of the incident gRPC API.
// The node of the impact must be a node name, because the incident service needs one. A measurement is a
// google.protobuf.Any in its JSON form: a JSON object with a @type.
//
// The limits keep the spec of a report below about 45 KiB. Each limit comes from the object that gets the value, and
// the lengths are in bytes. A writer can check its reports against the limits before it sends them.
//
// A user changes only responsePaused of an Incident. The API server sets the Node at the create, and the lists only
// grow. An impact keeps its entity, agent, reason and ladder.
package validation
