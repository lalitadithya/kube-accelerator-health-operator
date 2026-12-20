// Package podutil reads the pods of a node with a client, and evicts and deletes pods with client-go. It ports the pod
// functions of the informers package of node-drainer. The pods of a node come from the field index of the cache.
//
// A drain ignores the DaemonSet pods and the completed pods. A drain of the whole node also ignores a pod that stays
// after its grace period, or that is not ready for notReadyTimeout. A partial drain keeps such a pod, because it can
// hold a device handle. Package resourceclaimutil selects the pods of a partial drain.
//
// Each eviction and forced deletion has the UID and the resourceVersion of the observed pod as preconditions. A
// request is not the end of a pod: the next pass checks that the pod is gone.
package podutil
