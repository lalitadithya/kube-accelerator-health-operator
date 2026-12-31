// Package pods reads the pods of a node, evicts and deletes them, and finds the pods that use failed devices. The pods
// of a node come from the field index of the cache, with no DaemonSet pod. The time of the reconcile comes from the
// caller.
//
// A drain ignores the completed pods and the pods of the pipeline: the pods of an Incident and the test pods of the
// validation. A drain of the whole node also ignores a pod after the end of its grace. It ignores a pod that is not
// ready for longer than the NotReady limit. A partial drain keeps such pods: they can hold a device.
//
// An eviction sends the eviction timeout as the grace period. A pod of the mode Evict is overdue when it stays longer
// than the eviction timeout after its deletion time. Each eviction and deletion has the UID and the resourceVersion of
// the pod as preconditions.
//
// UsesDevice finds the pods that use a device of the device kinds: by the device annotation, a container limit or a
// claim of a DeviceClass. When it cannot tell the devices of a pod, the lookup fails, and the drain tries again.
package pods
