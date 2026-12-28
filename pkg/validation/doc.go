// Package validation implements the validation controller. It runs the tests of each ValidationRequest in Jobs, Pods
// or runners, and records the outcome on each node. A Job passes or fails by its condition, a Pod by its phase, and a
// runner by its conditions and passIf. A test that cannot run fails, and its result says why.
//
// It watches the test objects of each kind, and reads them from the cache. A Node delete queues the unfinished
// requests of the node, and a readiness change its NewNode requests.
//
// Requests of a node do not wait for each other: several workers run them at once. The remediation runs one request
// of a node at a time. A known risk: a new node in its NewNode request that also gets an Incident can run two
// validations at once.
//
// Test groups of one request that share a node run one after the other. An interrupted attempt holds its nodes
// until its test object is gone. A changed test of an attempt fails each pass.
//
// A NewNode request tests a node only when it meets the readiness criteria. A node that no longer meets them fails its
// attempt with NodeReadinessViolation.
package validation
