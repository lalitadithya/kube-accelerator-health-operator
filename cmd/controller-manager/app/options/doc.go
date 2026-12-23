// Package options holds the flags of the controller-manager: the generic flags, and a flag set for each controller.
//
// --controllers takes the names of the controllers as kube-controller-manager does: * for all, and -<name> to turn one
// off. Each controller has a client of its own, with its own QPS and burst. The defaults come from the scale test of
// NVSentinel, so that each controller keeps up with 100 nodes a second. The passes of the quarantine and the lifecycle
// controllers are not safe at the same time, so they have no flag of concurrent reconciles.
//
// With --use-service-account-credentials, each controller uses the token of the ServiceAccount <name>-controller. In
// a pod, the namespace of the pod holds the lease, the ServiceAccounts, the tests, the log collector pods and the
// DrainRequests. A flag can set another one.
// With --incidents-from-apiserver, the controllers read and write the Incidents in the group of the apiserver, which
// must be in the MongoDB mode.
//
// The secure metrics endpoint has a self-signed certificate, as in the scaffold of kubebuilder. A request needs a token
// and the right to get the non-resource URL /metrics.
package options
