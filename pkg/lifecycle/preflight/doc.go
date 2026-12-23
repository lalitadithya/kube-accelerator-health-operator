// Package preflight ports the preflight webhook of NVSentinel.
//
// The apiserver serves the webhook at Path, and reads the LifecyclePolicies and ValidationTests at its start. A rule
// whose test is absent or has no Pod template stops it.
//
// For a pod with a device, the top Preflight rule that matches decides. Each container of the Pod templates of its
// tests becomes a check after the init containers. A check gets the devices, NODE_NAME, and the workload variables and
// mounts of its glob lists. A gang rule adds a gang, and refuses a pod with no PodGroup. A rule over the cost limit of
// CEL, or another failed rule before the top rule, refuses the pod.
//
// Each check reports its faults to the incident relay of the node-agent of its node. The webhook mounts the folder of
// the socket with a hostPath volume, and puts the unix address in INCIDENT_SERVICE_ADDRESS. It adds PreflightLabel to
// each pod with checks. It reads and writes no object at admission. The preflight controller creates the gang
// ConfigMap of the pods with the label.
//
// At its start, each apiserver applies the entry of its template and retries a failed write. /readyz does not wait for
// the entry.
package preflight
