// Package cache gives the options of the one cache of the controller-manager, and its field indexes.
//
// The cache has one transform for each kind: Incident, Node, Pod, ValidationRequest, RemediationRequest,
// DrainRequest and ResourceClaim. Each transform keeps the fields that any controller reads, also when the controller
// does not run. A comment on each kept field names the controllers that read it. The specs check the exact object that
// a transform keeps, and that no kind keeps its managed fields.
//
// The Node rules of the PipelinePolicies give one set of Node keys, and the pod policies give the pod label keys.
// Thus the manager reads the PipelinePolicies once, at its start, for the controllers. Each controller reads this one
// cache through its own client. The Node keys also keep the state label of the incident controller.
//
// The field indexes give the pods of a node, with no DaemonSet pod, and the pods of a gang. Others give the Incidents
// and the ValidationRequests of a node. The informer of the ResourceClaims starts only when the node-agent records
// devices.
//
// The lifecycle test resources and the ConfigMap metadata of the apiserver have caches of their own. Never update a
// cached object.
package cache
