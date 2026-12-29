// Package validation checks the IncidentReports and the writes of the spec of an Incident.
//
// The apiserver has no admission: its storage checks each report that it serves. The incident service checks each
// report before its create, also for the custom resource.
//
// A report needs the node, the agent, a PascalCase reason and the status. The lists are optional, but each item of a
// list must be complete. At most one of id, name and label identifies an entity, as in the incident gRPC API. A
// measurement is the JSON form of a google.protobuf.Any, with a @type.
//
// The limits, in bytes, keep the spec of a report below about 75 KiB. A list over its count gives only that error.
// The agent is namespace/name of the service account of the call.
//
// The counts of the entries and of the impacts of each entry, also of the old spec, come first, with one error.
//
// Three writers change the spec of an Incident. The API server creates it and adds the impacts: the lists only grow.
// The key of an impact is its entity, reason and agent, and its recovery ladder cannot change. A user changes only
// responsePaused. The incident controller resolves the impacts with validation tests, and adds copies: impacts with its
// agent in a node entry, with a device entity, out of the cap. It sets resolved of a copy both ways.
package validation
