// Package app makes the command of the node-agent: the options, the configuration and the controller-runtime manager
// of the pod device mapper and of the incident relay.
//
// The chart runs the node-agent as a DaemonSet, so it has no leader election. It reads the kubelet at the address of
// --kubelet-host, with the token of the ServiceAccount of the pod, as NVSentinel does. The chart mounts the directory
// of the PodResources socket of the kubelet. The process does not start when the socket is not there.
//
// The incident relay is a runnable of the manager. It serves the socket of --incident-relay-socket in a folder of the
// host. It calls the apiserver with the token of the pod.
//
// The node-agent serves its metrics over HTTP, as NVSentinel does: a TokenReview for each scrape of each node gives
// too much load to the API server. It has the metrics of the client of the controller-manager. It records no span,
// because no trace continues on a pod. The incident relay passes the trace context of a caller to the apiserver.
package app
