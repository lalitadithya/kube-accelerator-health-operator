//go:build e2e

// Package flows holds the end-to-end flows. Each flow is one spec that goes from the report of a failure to the
// end of its Incident: the quarantine, the drain, the log collection, the remediation, the validation and the
// unquarantine. The flows of new nodes and of the preflight checks end in their own way.
//
// The flows share one set of policies and ValidationTests. The suite applies it, and restarts the processes one time,
// because they read the policies only when they start. A rule of a flow selects only the nodes with the label of the
// flow. Its drain selects only the pods in the namespaces of the prefix of the flow. Its impacts have the reasons of
// the flow. The apiserver has no Node, so only the reasons keep the flows apart there. Thus no rule of one flow acts
// on another flow, and the flows can run in any order.
//
// A flow cleans its nodes, and restores each other change that it makes.
//
// The cases that need no cluster are envtest specs of the controllers, with the roles of the chart.
package flows
