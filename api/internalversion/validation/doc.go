// Package validation checks IncidentReports and Incident spec writes.
//
// The apiserver has no admission, so its storage checks each served report. The incident service checks each report
// before its create, also for a custom resource.
//
// A report needs the node, agent, PascalCase reason and status. Lists are optional, but each item must be complete. An
// entity has at most one of id, name and label, as in the incident gRPC API. A measurement is a google.protobuf.Any in
// JSON, with a @type. The agent is namespace/name of the caller service account.
//
// Byte limits keep a report spec below about 75 KiB. A list over its count gives only that error. Entry and per-entry
// impact counts, also of the old spec, come first, with one error.
//
// Three writers change an Incident spec. The API server creates it and adds impacts: the lists only grow. An impact
// key is its entity, reason and agent; its recovery ladder cannot change. A user changes only responsePaused. The
// incident controller resolves impacts with validation tests. It adds copies to node entries: impacts with its agent
// and a device entity, out of the cap. It sets their resolved both ways.
package validation
