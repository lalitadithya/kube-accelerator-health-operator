// Package gang implements the gang controller of the lifecycle stage.
//
// The controller ports the gang controller of the preflight of NVSentinel. The full controller finds the gang of each
// pod that the preflight webhook prepared, with the gang discovery of the LifecyclePolicies. It writes the peers to the
// ConfigMap of the gang. Then a test such as an all-reduce can run across the pods of a workload. This scaffold only
// logs the gang pods.
//
// The gang volume, which only the preflight webhook adds, marks a gang pod. NVSentinel uses the namespaces that enable
// preflight in its place. Only a gang pod that gets an IP, or a new IP, queues a request.
//
// The cluster-wide Pod informer keeps only the fields that the controller reads of a gang pod, and only the identity of
// any other pod. The gang discovery of NVSentinel also reads the labels, the annotations, the phase and the deletion
// time of a gang pod. This scaffold has no gang discovery yet, so the cache drops them.
package gang
