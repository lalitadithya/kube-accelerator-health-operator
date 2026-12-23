// Package validation implements the validation controller, a port of the ValidationRequest controller of NVSentinel.
// It runs the tests of each ValidationRequest in Jobs, Pods or runners, and records the outcome on each node. A test
// that cannot run fails, and its result says why.
//
// A runner test with supportsBatchingNodes runs once on all the nodes of the request. A field that strict field
// validation refuses fails the test group. The request controls its resources and needs no finalizer, and the cleanup
// deletes no other resource.
//
// Unlike NVSentinel, the controller watches no test resource. It checks a running test each check period, or at its
// earlier timeout.
//
// A node runs one request at a time. An interrupted attempt keeps its nodes until its test resource is gone. A restart
// that removes or changes the test of an attempt keeps the nodes, with an error.
//
// A NewNode request tests a node only when it meets the readiness criteria. A node that no longer meets them fails its
// attempt with NodeReadinessViolation, and the retry waits. A change that a criterion reads wakes the request, else a
// pass after 30 seconds. A criterion on a field outside the cache fails the request.
package validation
