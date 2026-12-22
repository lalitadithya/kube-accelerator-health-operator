//go:build e2e

// Package remediation holds the end-to-end tests of the remediation stage: the reset of a failed GPU, as the GPU reset
// test of NVSentinel, a failure that stays open after its repair, and two recovery ladders. One ladder moves to its
// second device action when the reset fails. The other stops at a step that is wider than the failure, and the node
// stays quarantined.
//
// The specs share the policy of the suite. Its rules cordon and taint a node for each failure, evict the pods of the
// test workloads, and remediate each failure with no test. The release comes when the failure ends in the
// cool-down, which the e2e values set to one minute.
//
// The prototype has no janitor, so the specs do the work of a remediation plugin. After the release, the TTL
// controller deletes the Incident, so a spec reads its last version from a record of the states.
//
// The GPU reset spec runs on a real worker node, with the GPUs of the example DRA driver. The drain moves only the pod
// of the failed GPU. The ladder specs run on KWOK nodes, with a GPU that only the incidents name.
package remediation
