// Package preflight ports the preflight webhook of NVSentinel.
//
// The apiserver serves the webhook at Path, and reads the LifecyclePolicies and ValidationTests at its start. A rule
// whose test is absent or has no Pod template stops it.
//
// For a pod with a device, the top Preflight rule that matches decides. Each container of the Pod templates of its
// tests becomes a check after the init containers. A check gets the devices, NODE_NAME, and the workload variables and
// mounts of its glob lists. A gang rule adds a gang, and refuses a pod with no PodGroup.
//
// Each check reports its faults to the incident gRPC API with a pod token and the CA copy. Except for a dry run, the
// webhook writes the gang ConfigMap and the CA copy when its cache shows none, or another CA. A ConfigMap with its
// label counts as written. It refuses the pod after a failed write, or for another ConfigMap of the name. It refuses
// it when its cache has no list in half the request time.
//
// At its start, each apiserver applies the entry of its template and retries a failed write. /readyz waits for neither
// the entry nor the cache.
package preflight
