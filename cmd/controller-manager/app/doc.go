// Package app makes the command of the controller-manager. It connects the options, the table of the controllers, the
// configuration and the controller-runtime manager.
//
// The controllers, in the order of the pipeline, are quarantine, drainer, logcollector, remediation, validation,
// newnode, newnodegate, preflight and incident.
//
// The replicas elect a leader with one lease, and only the leader runs the controllers. The leader releases the lease
// when it stops. At shutdown, the manager waits up to 20 seconds for the reconciles in flight, so the termination
// grace period of the pod must be longer.
//
// The manager reads the PipelinePolicies, the LifecyclePolicies, the device kinds and the ValidationTests once, at the
// start, and gives them to each controller.
// The manager has one informer of each kind, and its cache keeps the fields that any controller reads, also when the
// controller does not run. Each controller reads this cache through its own client, with its own credentials. The
// start stops when an informer does not sync in --cache-sync-timeout.
//
// The controllers start no trace: a reconcile continues the trace in the annotation of its object.
//
// The specs run each replica of the binary as a process against envtest, as the chart runs it.
package app
