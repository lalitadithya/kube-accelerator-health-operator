// Package cache gives the options of the one cache of the controller-manager with its field indexes, and of the Node
// cache of the apiserver.
//
// Each kind has one transform, which keeps the fields that any controller reads, also when the controller does not
// run. A comment on each kept field names its readers. No transform keeps the managed fields. Never update a cached
// object.
//
// The labels are most of the memory of a Node informer. Thus a Node keeps only the label and annotation keys that the
// rules read, and a rule reads a dropped key as absent. A rule that reads a map with no fixed key keeps the whole map.
// A rule that uses the whole Node keeps all of metadata. Of the status, a Node keeps the conditions of the controllers
// and each top field that a NewNode rule or a readiness criterion reads.
//
// The cache gets no pod with the label pod-template-generation, which Kubernetes sets on each DaemonSet pod. It gets
// only the Jobs and runner objects of the validation tests. The field indexes give the pods of a node and of a gang,
// and the Incidents, the ValidationRequests and the ResourceSlices of a node.
package cache
