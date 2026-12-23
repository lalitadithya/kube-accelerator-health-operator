// Package cache gives the options of the one cache of the controller-manager, and its field indexes.
//
// Each kind has one transform, which keeps the fields that any controller reads, also when the controller does not
// run. A comment on each kept field names its readers. The specs check the exact object of each transform, with no
// managed fields. The Incidents, the RemediationRequests and the ValidationRequests share each string of a small set,
// such as a reason, through package unique.
//
// The cache gets no pod with the label pod-template-generation, which Kubernetes sets on each DaemonSet pod. The design
// accepts that no other pod has this label: a drain does not move such a pod, and no preflight gang gets it.
//
// The policies, the NewNode rules, the readiness criteria and the device kinds give the kept fields at the start. The
// field indexes give the pods of a node, with no DaemonSet pod, and of a gang. Others give the Incidents, the
// ValidationRequests and the ResourceSlices of a node. Some informers start only when the devices or the expressions
// need them. The lifecycle test resources and the ConfigMap metadata of the apiserver have caches of their own. Never
// update a cached object.
package cache
