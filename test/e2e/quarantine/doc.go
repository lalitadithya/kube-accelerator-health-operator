//go:build e2e

// Package quarantine holds the end-to-end tests of the quarantine stage. They port the end-to-end tests of
// fault-quarantine of NVSentinel, and its scale test.
//
// The policies of the suite have only quarantine sections, so no release comes. The deletion of the Incident lifts
// the quarantine, as a release does. The stage is level triggered: it puts back a part of the quarantine that someone
// else removes, where NVSentinel cancels the quarantine.
//
// The safeguards of the apiserver drop a failure that no rule selects, or whose policies all have a TRIPPED breaker.
// Then the node gets no Incident, but the failure gets its IncidentReport, which the specs read. The specs write the
// state of a breaker to its ConfigMap before they restart the quarantine controller and the apiserver. A reset writes
// CLOSED and restarts the quarantine controller.
//
// The scale spec loads the API server and the informers with pods of large metadata on each KWOK node. It reports
// failures on more nodes than the limit of the breaker, and checks that the breaker trips at the limit.
//
// Known gaps: the stage has no cursor CREATE and no force override. The specs that port the tests of these features
// check other results.
package quarantine
