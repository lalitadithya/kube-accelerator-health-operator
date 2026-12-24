// Package server is the apiserver: the generic API server of k8s.io/apiserver and the gRPC server of the incident
// service, in one process. The command adds the gRPC server after New, so the incident service can use the loopback
// client.
//
// The generic server serves the health and metrics endpoints, and the preflight admission webhook of the lifecycle
// stage. The kube-apiserver calls the webhook with no credentials, so the authorization allows the anonymous user on
// its path. With a storage, the server is also an aggregated API server for the Incidents and the IncidentReports.
//
// The Incidents are behind the watch cache. Its streamed lists need RequestWatchProgress, and its consistent lists use
// it to read from the cache: the server makes the feature checker of k8s.io/apiserver report it for the stores of mvcc.
//
// The readiness check of the Incidents fails until the first list of the cache, and then stays ready. A check that
// follows the cache would take all the replicas out of their Service at a failover of the database.
//
// At the shutdown, /readyz fails first, then the gRPC server stops, and last the generic server. Thus a gRPC request
// in flight can use the loopback client until it ends.
package server
