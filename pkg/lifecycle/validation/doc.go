// Package validation implements the validation controller of the lifecycle stage.
//
// The controller ports the ValidationRequest controller of the lifecycle-manager of NVSentinel. It runs the tests of
// each ValidationRequest, and records the outcome of each test on each node. The template of a ValidationTest is a
// Job, a Pod, or the custom resource of a Kubernetes-native test runner. A test that cannot run fails with a result
// that says why.
//
// A node runs one request at a time, and a test runs on one node at a time. An in-memory claim keeps a second request
// off a node.
//
// A pass has the five steps of package stage. Step 2 decides the status, and plans to delete the finished test
// resources and to start new attempts. Each status write has the resourceVersion of the read, so a stale pass gets a
// conflict. The request controls its test resources, so it needs no finalizer.
//
// The controller-manager reads the ValidationTests once, at its start. The controller binds a test pod to its node
// with nodeName.
//
// Known gaps: a request frees its node before it deletes its finished test resources. So a timed-out test that the
// controller cannot delete can run beside a second test.
package validation
