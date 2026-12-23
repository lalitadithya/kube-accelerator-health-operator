// Package resourceclaimutil finds the pods that use failed devices, from their device annotation and from their
// ResourceClaims in the cache. It ports the partial drain of the informers package of node-drainer.
//
// The node-agent lists the devices of each pod in an annotation, by device-plugin resource name or by DRA driver.
// When a pod can use a failed device that the annotation does not show, the lookup fails, and the drain tries again.
//
// UsesDevice finds the pods that use any device of the device kinds, for a drain of only these pods: a pod with the
// annotation, a container limit of a resource name, or a claim of a DeviceClass. A claim that the cache does not have
// fails the check, and the drain tries again.
package resourceclaimutil
