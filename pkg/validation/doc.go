// Package validation implements the validation controller. It runs the tests of each ValidationRequest in Jobs or
// runner objects, and records the outcome on each node. The successCondition and the failureCondition of a test in
// status.conditions give the outcome of its object, and passIf can fail a pass. A test that cannot run, such as a Pod
// template of a preflight check, fails, and its result says why.
//
// A pass decides, creates and deletes the test objects, and then applies the status once. It deletes only the objects
// of the attempts that the stored status ended, so each result is durable first. A pass on a cached request that is
// older than the last write of the controller ends with no API call. The condition Validated follows the phase, and
// its message holds the error of a failed pass.
//
// A change of the conditions of a test object, or its delete, queues its request. Its create does not. A Node delete
// queues the unfinished requests of the node, and a readiness change its NewNode requests.
//
// Requests of a node do not wait for each other. Test groups of one request that share a node run one after the
// other. An interrupted attempt holds its nodes until its test object is gone. A changed test of an attempt fails each
// pass. A NewNode request tests a node only when it meets the readiness criteria.
package validation
