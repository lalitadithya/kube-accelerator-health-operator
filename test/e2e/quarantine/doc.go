//go:build e2e

// Package quarantine holds the end-to-end tests of the quarantine stage. They port the end-to-end tests of
// fault-quarantine of NVSentinel, and its scale test.
//
// The policies of the suite have only quarantine sections, so the stage lifts the quarantine when the failures end,
// and the Incident goes. A user stops the response to the failures of a node with spec.responsePaused of its Incident.
//
// The apiserver drops a failure that no rule selects. Then the node gets no Incident, but the failure gets its
// IncidentReport, which the specs read. Only the quarantine stage reads the circuit breakers. The specs write the state
// of a breaker to its ConfigMap before they restart the quarantine controller. A reset writes CLOSED and restarts the
// quarantine controller.
//
// The breaker spec reports failures on more nodes than the limit of the breaker, and checks that the breaker trips at
// the limit.
//
// Known gaps: the stage has no cursor CREATE and no force override. The breaker spec that ports the test of the cursor
// CREATE checks other results.
package quarantine
