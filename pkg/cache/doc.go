// Package cache gives the options of the one cache of the controller-manager, its field indexes, and the view of
// each controller.
//
// The cache is global: each transform keeps the fields that any controller reads, also when the controller does not
// run. The Node rules and the pod policies of the PipelinePolicies give the labels and the annotations that the cache
// keeps. Thus the manager reads the PipelinePolicies once, when it starts, and gives them to the controllers.
//
// Each controller reads the cache through its view, which keeps only the fields that the controller reads. Of an
// Incident, a view keeps the common part, the section of its own stage and all the conditions. Thus a stage cannot
// read the section of another stage. The specs use the same views, so a spec that reads a dropped field fails.
//
// The field indexes give the pods of a node, with no DaemonSet pod, and the ValidationRequests of a node. The
// informer of the ResourceClaims starts only when the pod device mapper records devices.
//
// The test resources of the lifecycle controller have a cache of their own. Never update a cached object.
package cache
