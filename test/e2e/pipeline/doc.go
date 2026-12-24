//go:build e2e

// Package pipeline holds the end-to-end tests of the full pipeline: the quarantine, the drain, the log collection, the
// remediation with its validation, and the release.
//
// The smoke tests run on a real node with GPU pods. The fault management tests run on a KWOK node, with a quarantine
// rule that only cordons. The specs do the work of a remediation plugin.
//
// The specs check the conditions and the sections of the Incident. The smoke tests also check the state label of the
// node. The incident controller deletes a released Incident, so the specs read its last version from a record.
//
// Some results differ from the ported tests by design. A manual uncordon cancels nothing: the quarantine stage cordons
// the node again. A GPU impact whose first step acts on the node goes into a node entry. After a failed remediation,
// the quarantine holds the node. An impact with validation tests ends when its validation passes.
//
// Known gaps: the specs do not port TestDryRunMode or the audit log steps, because the prototype does not have them.
package pipeline
