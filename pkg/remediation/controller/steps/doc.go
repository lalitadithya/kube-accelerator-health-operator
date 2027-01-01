// Package steps holds the steps of the remediation ladders. Each recovery step of the merged ladder of an entity gives
// a Remediate, a CoolOff and a Validate. A step wider than the entry gives an Escalate. A merged ladder of more than
// 16 steps gives a Fail.
//
// Execute runs a step once, and gives the message of Remediated. IsRunning tells whether its request runs. Cancel tells
// whether it can stop: a started Remediate or Validate cannot, also one that the cache misses.
//
// Remediate creates the RemediationRequest of its action, and waits for its end, with no timeout.
//
// CoolOff reads the condition CoolOff of the request of its recovery step. With none, it judges whether the impacts
// resolved in the cool-down, and records it. Impacts with validation tests do not count.
//
// Validate creates the ValidationRequest of its recovery step. With no test it passes, and with more than MaxTests it
// fails. A pass counts while the impacts stay resolved.
//
// Escalate requests the escalation of each unresolved impact of its entity, also one with tests, with its count, and
// succeeds when none is unresolved. After a failed test or step, the controller can fail the ladder there. Escalated
// needs the current count.
package steps
