// Package framework is the shared code of the end-to-end tests.
//
// The tests run against the development environment of `make e2e-env`. The framework uses the kubeconfig context
// kind-accelerator-health, or the context in E2E_KUBE_CONTEXT.
//
// Setup fails the suite when the cluster lacks a component, or has policies that are not of the tests. It removes the
// test policies and tests, and the breaker states of an earlier run, and creates the KWOK nodes that are gone. It fails
// in seconds when KWOK runs no pod. The processes read the policies only when they start. Thus UsePolicies applies the
// policies and the ValidationTests, and restarts the Deployments.
//
// A write runs again after a transient error.
//
// A spec selects a clean node. Its cleanup deletes the Incident first, so no stage quarantines the node again. The
// deletion leaves the quarantine, so the cleanup then removes the requests, the cordon, and the test labels and taints.
// The test pods tolerate each taint, so only the drain evicts them.
//
// The incident client reports with the token of a pod whose account has the Role admin-incidents-all. A StateRecorder
// keeps the states of the pipeline of the Incident of a node, and its last version after the deletion.
package framework
