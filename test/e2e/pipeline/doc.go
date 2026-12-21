//go:build e2e

// Package pipeline holds the end-to-end tests of the full pipeline: the quarantine, the drain, the remediation with
// its validation, and the release. They port the smoke tests and the fault management tests of NVSentinel.
//
// The smoke tests run on a real node with GPU pods. The fault management tests run on a KWOK node with the policies
// of the Tilt environment of NVSentinel. The specs do the work of a remediation plugin.
//
// The specs check the conditions and the sections of the Incident, where NVSentinel checks labels, annotations and
// node conditions. The TTL controller deletes a released Incident, so the specs read its last version from a record.
//
// The specs differ from NVSentinel on purpose. A manual uncordon cancels nothing: the quarantine stage cordons the
// node again. A GPU fault whose first step acts on the node is a node fault. A new action restarts the remediation;
// the end of one fault changes no plan. After a failed remediation, the quarantine holds the node. A fault with
// validation tests ends when its validation passes.
//
// Known gaps: the specs do not port TestDryRunMode, or the steps for the audit logs and the log collector. The
// prototype has none of them.
package pipeline
