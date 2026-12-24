// Package podutil reads the pods of a node with a client, and evicts and deletes pods with client-go. The pods of a
// node come from the field index of the cache. Each function reads the time of the pass from its caller.
//
// A drain ignores the DaemonSet pods, the completed pods, and the pods of the pipeline: the pods of an Incident and the
// pods with the label of a validation test in the test namespace. A drain of the whole node also ignores a pod after
// its deletion time, the end of its grace. It also ignores a pod that is not ready for longer than the NotReady limit.
// A partial drain keeps such a pod, because it can hold a device handle. Package resourceclaimutil selects the pods of
// a partial drain.
//
// An eviction sends the eviction timeout as the grace period of the pod. A pod of the mode Evict that stays longer
// than the eviction timeout after its deletion time is overdue. Each eviction and forced deletion has the UID and the
// resourceVersion of the observed pod as preconditions. A request is not the end of a pod: the next pass checks that
// the pod is gone.
package podutil
