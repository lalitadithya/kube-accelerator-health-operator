//go:build e2e

// Package lifecycle holds the end-to-end tests of the lifecycle stage: the ValidationRequests and the new nodes.
//
// The environment has no test runner, so the specs install the CRD of a stand-in and do the work of its controller.
// A test runner gives the validation controller and the cache of the controller-manager their rights with a ClusterRole
// that the chart aggregates.
//
// The specs create a ValidationRequest on two real nodes, as a cluster admin does. They also create new KWOK nodes with
// the gate taint of the controller-manager, as a kubelet does at registration. The readiness criterion of the Tiltfile
// reads a label. A new node gets this label at its create, or later in the spec of a node that waits. A new node that
// passes its tests loses the gate taint, and a new node that fails them keeps it.
package lifecycle
