//go:build e2e

// Package pipeline holds the end-to-end tests of the full pipeline: the quarantine, the drain, the remediation and
// the revalidation. They port the smoke tests and the fault management tests of NVSentinel.
//
// The smoke tests run on a real node with GPU pods. The fault management tests run on a KWOK node with the policies
// of the Tilt environment of NVSentinel. The prototype has no janitor, so the specs do the work of a remediation
// plugin.
//
// The specs check the conditions and the sections of the Incident, where NVSentinel checks labels, annotations and
// node conditions. After the release, the TTL controller deletes the Incident, so the specs read its last version from
// a record of its states.
//
// The specs differ from NVSentinel on purpose. A manual uncordon cancels nothing: the quarantine stage cordons the
// node again. The end of a failure does not stop a drain. The specs also show that the remediation stage decides the
// remediation of an Incident once. After a failed remediation, the quarantine holds the node until someone deletes
// the Incident.
//
// Known gaps: the specs do not port TestDryRunMode, or the steps for the audit logs and the log collector. The
// prototype has none of them.
package pipeline
