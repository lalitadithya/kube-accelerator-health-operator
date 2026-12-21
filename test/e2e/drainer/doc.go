//go:build e2e

// Package drainer holds the end-to-end tests of the drain stage. They port the end-to-end tests of node-drainer of
// NVSentinel. The conditions of the Incident replace the state label of NVSentinel.
//
// Each Ordered container applies its own policies, as each test of NVSentinel applies its own ConfigMap. It restarts
// each controller that reads the policies, so the controllers read only the policies of the container. The drain
// rules match only a node with the drain label of the specs.
//
// A policy with no remediation section stops the pipeline at the remediation, so the quarantine stage lifts the
// quarantine when the failure ends. Then the TTL controller deletes the Incident, and a new failure gets a new
// Incident, as a new session of NVSentinel.
// A drain section with `enabled: false` stops the drain, as drain.stop of NVSentinel.
//
// The partial drain runs on a real node, where the pod device mapper writes the GPUs of the pods of the example DRA
// driver.
//
// Known gaps: the specs do not port the retry of a partial drain for a GPU with no UUID. The incident service
// refuses a failure of a device that does not name the device.
package drainer
