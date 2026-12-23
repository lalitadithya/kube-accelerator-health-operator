//go:build e2e

// Package preflight holds the end-to-end tests of the preflight webhook of the lifecycle stage. They port the
// end-to-end test of the preflight of NVSentinel.
//
// The checks are stand-in checks, and no NVSentinel image. A check of busybox writes its node, a workload variable and
// a workload mount to its termination message. The health check client with --once reports the incident of an
// annotation of its node to the incident gRPC API, and fails. A pod on a real node of kind claims a simulated GPU.
//
// The specs apply a LifecyclePolicy with a Preflight rule for the namespaces of the prefix e2e-preflight. The apiserver
// writes the entry of the webhook after its start, so the specs wait until a dry run of a pod gets the checks.
package preflight
