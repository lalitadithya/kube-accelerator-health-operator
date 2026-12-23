//go:build e2e

// Package lifecycle holds the end-to-end tests of the lifecycle stage. They port the end-to-end tests of the
// ValidationRequest controller of the lifecycle-manager of NVSentinel.
//
// The environment has no test runner, so the specs install the CRD of a stand-in and do the work of its controller.
// The stand-in has the shape of the Certification of NVCRE. A test runner gives the lifecycle controller its rights
// with a ClusterRole that the chart aggregates.
//
// The specs create a ValidationRequest on two real nodes, as a cluster admin does. They also create new KWOK nodes with
// the gate taint of the controller-manager, as a kubelet does at registration. The readiness criterion of the Tilt
// values reads a label. A new node gets this label at its create, or later in the spec of a node that waits. A new
// node that passes its tests loses the gate taint, and a new node that fails them keeps it.
package lifecycle
