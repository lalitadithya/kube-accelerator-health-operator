//go:build e2e

// Package incidents holds the end-to-end tests of the Incidents: the TTL controller, the node condition controller,
// the history, and the writes for a Node that someone deleted or created again.
//
// The policy of the suite has a rule that selects each incident, so the safeguards of the apiserver keep the incidents
// of the specs. Its only section is a remediation that is off, so it changes no stage. A spec that needs a stage gives
// its own rule a higher priority, and its cleanup restarts the controllers after the deletion of its policy.
//
// The specs test each rule of the TTL controller except the TTL of 14 days.
//
// The specs of the node condition controller use KWOK nodes. KWOK merges the conditions of a node by type, so the
// conditions of the controller stay, as on a node with a kubelet. The Incident is the source of truth: the controller
// applies again a condition that someone removes or changes.
//
// The environment turns on the history of the incident service, which writes the IncidentReports. The specs do not
// stop the apiserver: in the MongoDB mode, the namespaces of the other specs cannot go while its APIService is not
// Available.
package incidents
