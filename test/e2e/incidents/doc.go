//go:build e2e

// Package incidents holds the end-to-end tests of the Incidents. They cover the Node conditions of the incident
// controller, the deletion of a Node and the history. They also cover the checks of the writes of a user, and the
// reports of the health check client of the README.
//
// The policy of the suite has a rule that selects each incident, so the apiserver drops no incident of the specs. Its
// only section is a remediation that is off, so it changes no stage.
//
// The specs of the Node conditions use KWOK nodes. KWOK merges the conditions of a node by type, so the conditions
// of the controller stay, as on a node with a kubelet.
//
// The environment turns on the history of the incident service, which writes the IncidentReports. The specs do not
// stop the apiserver: in a database mode, the namespaces of the other specs cannot go while its APIService is not
// Available.
//
// The health check client runs on each real worker node. Its spec writes the annotation of the client on a real
// node, as a user of the README does. The client reports the annotation with the token of its pod.
package incidents
