// Package resourceclaimutil finds the pods that use failed devices, from their device annotation and from their
// ResourceClaims in the cache. It ports the partial drain of the informers package of node-drainer.
//
// The pod device mapper lists the devices of each pod in an annotation, by device-plugin resource name or by DRA
// driver. When a pod can use a failed device that the annotation does not show, the lookup fails, and the drain tries
// again.
package resourceclaimutil
