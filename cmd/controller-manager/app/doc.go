// Package app makes the command of the controller-manager. It connects the options, the table of the controllers, the
// configuration and the controller-runtime manager.
//
// The controllers, in the order of the pipeline, are quarantine, drainer, remediation, revalidation, lifecycle, TTL
// and node conditions.
//
// The replicas elect a leader with one lease, and only the leader runs the controllers. The leader releases the lease
// when it stops, so another replica takes over before the lease expires. At shutdown, the manager waits up to 20
// seconds for the reconciles in flight, so the termination grace period of the pod must be longer.
//
// Each controller reads what it needs at its start, such as its PipelinePolicies, and has a client of its own. The
// manager has one informer of each kind. Its cache keeps only the fields that the enabled controllers read, and no
// managed fields. Each controller reads the cache through a view, with the transforms of its own cache.
//
// The controllers start no trace: a pass continues the trace in the annotation of its object.
//
// The specs build the binary, and run each replica as a process of its own against envtest, as the chart runs it.
package app
