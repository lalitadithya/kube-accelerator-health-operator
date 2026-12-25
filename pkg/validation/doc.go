// Package validation implements the validation controller. It runs the tests of each ValidationRequest in Jobs, Pods
// or runners, and records the outcome on each node. A test that cannot run fails, and its result says why.
//
// The controller watches no test object, and checks a running test each check period. A Node delete queues the
// unfinished requests of the node, and a readiness change its NewNode requests.
//
// A request does not wait for another request of its nodes, so several workers run requests at the same time. The
// remediation runs one request of a node at a time. A known risk: a new node in its NewNode request that also gets an
// Incident can run two validations at the same time.
//
// Test groups of one request that share a node run one after the other. An interrupted attempt holds its nodes
// until its test object is gone. A changed test of an attempt fails each pass: restore the test, or delete the request.
//
// A NewNode request tests a node only when it meets the readiness criteria. A node that no longer meets them fails its
// attempt with NodeReadinessViolation. A criterion on a field outside the cache fails each test.
package validation
