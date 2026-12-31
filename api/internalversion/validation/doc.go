// Package validation checks IncidentReports.
//
// The apiserver has no admission, so its storage checks each served report. The incident service checks each report
// before its create, also for a custom resource.
//
// A report needs the node, agent, PascalCase reason and status. Lists are optional, but each item must be complete. An
// entity has at most one of id, name and label, as in the incident gRPC API. A measurement is a google.protobuf.Any in
// JSON, with a @type. The agent is namespace/name of the caller service account.
//
// Byte limits keep a report spec below about 75 KiB. A list over its count gives only that error.
//
// No check runs on the writes of an Incident spec: RBAC decides who may write an Incident. The incident service
// checks the calls of the agents in its write path.
package validation
