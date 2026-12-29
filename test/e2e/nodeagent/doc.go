//go:build e2e

// Package nodeagent holds the end-to-end tests of the rights of the node-agent.
//
// A spec takes a token of the ServiceAccount of the node-agent, bound to a node-agent pod, as the kubelet gives it to
// the pod. With this token, the ValidatingAdmissionPolicy of the chart allows a change of the device annotation of a
// pod of the same node. It refuses each change of a pod of another node.
package nodeagent
