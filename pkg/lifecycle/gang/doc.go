// Package gang ports the gang coordination of the preflight of NVSentinel: the gang ConfigMap and the PodGroup lookups,
// which the preflight webhook shares, and the preflight controller.
//
// The Preflight rule of a pod can have a gang discovery: native Kubernetes, or a PodGroup scheduler such as Volcano or
// KAI. The pod names its PodGroup, and the PodGroup gives the size of the gang. At admission, the webhook adds the gang
// volume and the gang variables, and records the rule, the PodGroup and the checks on the pod. It also creates the gang
// ConfigMap with the size 0.
//
// The controller writes the size and the peers to the ConfigMap of the gang volume. A gang pod that gets an IP, or a
// new IP, queues its gang. A pass reads the gang pods through the index of the cache, and the PodGroup with the
// account of the controller. It applies the data keys with server-side apply and force, with the PodGroup as owner.
// Thus Kubernetes deletes the ConfigMap with its PodGroup. An absent PodGroup or size, two pods with other records, or
// a large ConfigMap is an error, and the pass tries again.
package gang
