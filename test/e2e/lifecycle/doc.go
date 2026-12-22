//go:build e2e

// Package lifecycle holds the end-to-end tests of the lifecycle stage. They port the end-to-end tests of the
// ValidationRequest controller of the lifecycle-manager of NVSentinel.
//
// The environment has no test runner, so the specs install the CRD of a stand-in and do the work of its controller.
// The stand-in has the shape of the Certification of NVCRE. A test runner gives the lifecycle controller its rights
// with a ClusterRole that the chart aggregates.
//
// The specs create a ValidationRequest on two real nodes, as a cluster admin does.
package lifecycle
