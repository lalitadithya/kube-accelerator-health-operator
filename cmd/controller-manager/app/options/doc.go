// Package options holds the flags of the controller-manager: the generic flags, and a flag set for each controller.
//
// --controllers takes the names of the controllers: * for all, and -<name> to turn one off. Each controller has a
// client of its own, with its own QPS and burst. The defaults come from a scale test, so that each controller keeps up
// with 100 nodes a second. The newnode controller keeps its batches of new Nodes in memory. Thus it runs one pass at a
// time, with no flag of concurrent reconciles.
//
// With --use-service-account-credentials, each controller uses the token of the ServiceAccount <name>-controller. In
// a pod, the namespace of the pod holds the lease, the ServiceAccounts, the tests, the log collector pods and the
// DrainRequests. A flag can set another one.
// With --incidents-from-apiserver, the controllers send the requests of the Incidents straight to the apiserver of
// --apiserver-url, which must keep the Incidents in its database.
//
// The secure metrics endpoint has a self-signed certificate. A request needs a token and the right to get the
// non-resource URL /metrics.
package options
