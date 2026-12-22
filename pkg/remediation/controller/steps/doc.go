// Package steps holds the steps of the recovery ladder of the remediation stage. Each rung of the merged ladder of an
// entity gives a Remediate, a CoolOff and a Validate. A rung wider than the failure gives a Stop, and an entity that
// cannot run gives one Fail.
//
// Each step holds only the values that it needs. Execute runs it for one pass, and returns a Result with the message
// of Remediated. IsActive tells whether its request runs, and Cancel whether it can stop now: a started Remediate or
// Validate cannot stop until it ends.
//
// Remediate creates the RemediationRequest of its action, and follows it to its end, with no timeout. A deleted
// request comes back.
//
// CoolOff reads the condition CoolOff of the RemediationRequest of its rung. With no condition, it judges whether the
// failure resolved in the cool-down after the success, and applies the result to the request. The impacts that their
// validation resolves do not count.
//
// Validate creates the ValidationRequest of its rung. With no test it passes, and with more than MaxTests it fails. A
// pass counts only while the failure stays resolved.
//
// A request of the Incident of another node fails the step.
package steps
