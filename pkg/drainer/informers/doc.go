// Package informers reads the pods, the nodes and the ResourceClaims of the drain stage from the cache of the manager,
// and evicts and deletes pods. It ports the informers package of node-drainer to the cache of controller-runtime,
// with a field index of the pods by node.
//
// The cache transforms keep only the fields that the drains and the Node rules read: never update a cached object.
//
// A drain ignores the DaemonSet pods and the completed pods. A drain of the whole node also ignores a pod that stays
// after its grace period, or that is not ready for notReadyTimeout. A partial drain keeps such a pod, because it can
// hold a device handle.
//
// A partial drain selects the pods that use the failed devices: the pod device mapper lists the devices of each pod in
// an annotation, by device-plugin resource name or by DRA driver. When a pod can use a failed device that the
// annotation does not show, the drain fails and tries again.
//
// Each eviction and forced deletion has the UID and the resourceVersion of the observed pod as preconditions. A
// request is not the end of a pod: the next pass checks that the pod is gone.
package informers
