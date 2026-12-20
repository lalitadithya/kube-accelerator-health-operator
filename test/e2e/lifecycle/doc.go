//go:build e2e

// Package lifecycle holds the end-to-end tests of the lifecycle stage. They port the end-to-end tests of the
// lifecycle-manager and of the preflight of NVSentinel.
//
// The environment has no test runner and no gang scheduler, so the specs install the CRDs of stand-ins and do the
// work of their controllers. The stand-ins have the shape of the Certification of NVCRE and of the PodGroup of KAI. A
// test runner gives the lifecycle controller its rights with a ClusterRole that the chart aggregates.
//
// The specs of a ValidationRequest create the request on two real nodes, as a cluster admin does. The new nodes are
// KWOK nodes that join the cluster cordoned, as a node provisioner registers them with the gate of a NewNode rule.
//
// Known gaps: the prototype does not do these steps yet, so their specs are pending:
//   - the checks and the gang volume that the preflight webhook adds to the pods of a gang.
//   - the ConfigMap of the peers of a gang, and its deletion with the PodGroup.
//   - the ValidationRequest of the new nodes, and the check of the readiness criteria of a NewNode rule.
//   - the uncordon of the new nodes that pass.
package lifecycle
