// Package framework is the shared code of the end-to-end tests. It ports the helpers of the end-to-end tests of
// NVSentinel (tests/helpers).
//
// The tests run against the development environment that Tilt deploys with E2E=1. The framework uses the kubeconfig
// context kind-accelerator-health, or the context in E2E_KUBE_CONTEXT.
//
// Setup fails the suite when the cluster lacks a component, or has policies that are not of the tests. It removes the
// test policies and the circuit breaker states of an earlier run, and creates the KWOK nodes that are gone. The
// controllers and the apiserver read the policies only when they start. Thus UsePolicies applies the policies and
// restarts the Deployments.
//
// A spec selects a clean node. Its cleanup deletes the Incident first, so no stage quarantines the node again. The
// deletion does not change the node, so the cleanup then removes the requests, the cordon, and the test labels and
// taints. The test pods tolerate each taint, so only the drain evicts them.
//
// The incident client sends the incidents to the gRPC API of the apiserver, with the token of a privileged reporter
// pod. A StateRecorder watches the Incident of a node, and keeps its states and its last version after the deletion.
package framework
