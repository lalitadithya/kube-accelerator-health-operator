// Package validation implements the validation controller of the ValidationRequests. It runs the tests of each
// ValidationRequest in Jobs, Pods or runners, and records the outcome on each node. A test that cannot run fails, and
// its result says why. A test that the batch policy Ignore skips fails each node group target. Each test object has
// the label of a validation test.
//
// A runner test with supportsBatchingNodes runs once on all the nodes. The request controls its test objects.
//
// The controller watches no test object, and checks a running test each check period. A Node delete queues the
// unfinished requests of the node, and a readiness change its NewNode requests. A request that frees nodes queues the
// Pending requests.
//
// A request holds the nodes of its test groups until it ends. An interrupted attempt keeps its nodes until its test
// object is gone. A changed test of an attempt keeps the nodes, with an error: restore the test, or delete the request.
//
// A NewNode request tests a node only when it meets the readiness criteria. A node that no longer meets them fails its
// attempt with NodeReadinessViolation. A criterion on a field outside the cache fails each test.
package validation
