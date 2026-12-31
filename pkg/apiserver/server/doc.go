// Package server is the apiserver: the generic API server of k8s.io/apiserver and the gRPC server of the incident
// service, in one process. The command adds the gRPC server after New, so the incident service can use the loopback
// client.
//
// The generic server serves the health and metrics endpoints and the admission webhooks. The kube-apiserver calls a
// webhook with no credentials, so the authorization allows the anonymous user on its path. With a storage, the server
// is also an aggregated API server for the database resources: the Incidents, IncidentReports, or both.
//
// The Incidents are behind the watch cache. Its streamed lists need RequestWatchProgress, so the server makes the
// k8s.io/apiserver feature checker report it for the mvcc stores.
//
// A check reads the database revision in each period. It fails after three failed reads in a row, until a read works.
// With the Incidents, a second check fails until the first cache list, then stays ready: a database failover keeps the
// replicas in their Service.
//
// At shutdown, /readyz fails first, then the gRPC server stops, and last the generic server. Thus a gRPC request in
// flight can use the loopback client until it ends.
package server
