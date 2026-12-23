// Package cache gives the options of the one cache of the controller-manager, and its field indexes.
//
// Each kind has one transform, which keeps the fields that any controller reads, also when the controller does not
// run. A comment on each kept field names its readers. The specs check the exact object that a transform keeps, with
// no managed fields.
//
// The PipelinePolicies give the Node keys and the pod label keys. The NewNode rules and the readiness criteria add the
// fields that they read. Thus the manager reads the policies once, at its start. Each controller reads this one cache
// through its own client.
//
// The field indexes give the pods of a node, with no DaemonSet pod, and the pods of a gang. Others give the Incidents,
// the ValidationRequests and the ResourceSlices of a node. The informer of the ResourceClaims starts only when the
// node-agent records devices. The informer of the ResourceSlices starts only when an expression reads them. When each
// read is a comprehension whose predicate tests the driver, it keeps whole only the slices of these drivers.
//
// The lifecycle test resources and the ConfigMap metadata of the apiserver have caches of their own. Never update a
// cached object.
package cache
