// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say. It ports node-drainer of NVSentinel in Kubernetes mode, and records each drain with the
// condition Drained.
//
// A pass has the five steps of package stage. It acts only when the condition Quarantined has the generation of the
// Incident and shows that the quarantine holds the node. A rule that turns the drain off, or no rule, stops the drain
// with no write.
//
// An Incident gets one drain: of the whole node, or of the pods of the failed devices. A partial drain fails and
// tries again when the pod device mapper does not record the kind of a device. The stage never drains more in its
// place. A later failure can widen the drain. A failure that ends never narrows it, and the resolution does not stop
// it. A resolved Incident whose drain never started gets Skipped.
//
// A pass waits for no pod: a change of a pod of the node queues the Incident, and a time limit gives a requeue.
//
// Known gaps: a drain does not start again when the quarantine holds the node again.
package controller
