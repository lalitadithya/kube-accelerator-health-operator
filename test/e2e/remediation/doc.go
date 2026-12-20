//go:build e2e

// Package remediation holds the end-to-end tests of the remediation stage. They port the end-to-end tests of
// fault-remediation of NVSentinel, and its GPU reset test.
//
// The specs share the policy of the suite. Its rules cordon and taint a node for each failure, evict the pods of the
// test workloads, and remediate each failure. Its revalidation rule names no test, so the release comes after the
// remediation and the end of the failures.
//
// The prototype has no janitor, so the specs do the work of a remediation plugin. The remediation controller lists
// each Incident at its start, so it needs no cold-start query. After the release, the TTL controller deletes the
// Incident, so a spec reads its last version from a record of the states. A new request can reuse the name of a
// deleted request, so the specs compare the UIDs.
//
// The GPU reset spec runs on a real worker node, with the GPUs of the example DRA driver. A rule that turns off the
// remediation stops the pipeline at the remediation stage, which then writes no condition and no section.
//
// Known gaps: one spec is pending, because a failure that arrives while a RemediationRequest runs gets no remediation.
package remediation
