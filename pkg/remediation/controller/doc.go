// Package controller implements the remediation stage: it creates the RemediationRequest that a remediation plugin
// performs on the node of an Incident, and records the condition Remediated.
//
// It ports fault-remediation of NVSentinel in Kubernetes mode, for the first step of the recovery ladder. A pass acts
// only when the condition Drained has the generation of the Incident and the reason Succeeded or Skipped.
//
// The remediation sections of the PipelinePolicies decide on the open failures and the live Node. A stop rule, or no
// rule, writes nothing. A decision writes InProgress, and the next pass creates its request. The stage remediates
// only nodes and devices: a first step at another scope, or open failures with no action, give Failed.
//
// The Incident is the source of truth: the stage creates the request again after a deletion, and the decision stands
// after the resolution. A resolved Incident with no remediation gets Skipped. No timer ends a remediation, a
// remediation that ended is final, and the stage deletes no request.
//
// Known gaps: a failure that opens again on the same Incident gets no fresh start. One rule decides for all the open
// failures: a stop rule of one GPU stops the reset of another GPU.
package controller
