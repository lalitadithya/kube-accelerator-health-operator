// Package steps holds the steps of the recovery ladder of the remediation stage. Each rung of the merged ladder of an
// entity gives a Remediate, a CoolOff and a Validate. A rung on the node in a device failure gives an Escalate. A rung
// on a node group, or an entity that cannot run, gives a Fail.
//
// Execute runs a step for one pass, and gives the message of Remediated. IsActive tells whether its request runs.
// Cancel tells whether it can stop now: a started Remediate or Validate cannot.
//
// Remediate creates the RemediationRequest of its action, and waits for its end, with no timeout.
//
// CoolOff reads the condition CoolOff of the request of its rung. With none, it judges whether the failure resolved in
// the cool-down after the success, and records the result. Impacts with validation tests do not count.
//
// Validate creates the ValidationRequest of its rung. With no test it passes, and with more than MaxTests it fails. A
// pass counts while the failure stays resolved.
//
// Escalate requests the escalation of each open impact of its entity, also one with tests. It succeeds when none is
// open. After a failed test, the controller can fail the ladder there.
package steps
