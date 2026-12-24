//go:build e2e

// Package quarantine holds the end-to-end tests of the quarantine stage, with a scale test of its circuit breaker.
//
// The policies of the suite have only quarantine sections, so the stage lifts the quarantine when the failures end,
// and the Incident goes. A user stops the response to the failures of a node with spec.responsePaused of its Incident.
//
// The apiserver drops a failure that no rule selects. Then the node gets no Incident, but the failure gets its
// IncidentReport, which the specs read.
//
// The breaker spec reports failures on more nodes than the limit of the breaker, and checks that the breaker trips at
// the limit. A reset writes CLOSED to the ConfigMap of the policy, and restarts the controller-manager. The restart
// keeps the state, but each window starts empty, so the blocked nodes go into quarantine at once.
//
// Known gaps: the stage has no cursor CREATE and no force override. The breaker spec that ports the test of the cursor
// CREATE checks other results.
package quarantine
