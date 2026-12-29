// Package options holds the flags and the options of the apiserver.
//
// --mongodb-uri-file selects MongoDB as the database, --postgresql-uri-file PostgreSQL, one at most.
// --incidents-storage and --history-storage put the Incidents and the IncidentReports in it, and the apiserver serves
// them as their CRDs do. Incidents in the database need their history there too, and a database needs a resource. With
// no database, the apiserver serves no API group. A connection string can hold credentials: it comes from a file, such
// as a key of a Secret. --postgresql-sslmode has no default: allow and prefer can fall back to no TLS, which must be a
// choice.
//
// The apiserver is an aggregated API server with no generic storage options, no admission, no priority and fairness,
// and no profiles: the kube-apiserver applies them. The storage checks each report. The authorization allows the
// path of the preflight webhook: the kube-apiserver calls it with no credentials.
//
// --audit-policy-file and --audit-log-path turn on the audit of the incident gRPC API, and of the served API group.
//
// The feature gate DetectCacheInconsistency stays on: the watch cache compares a digest of its objects with the
// storage.
//
// The secure port is 10250. Some managed clusters let the control plane get to the pods only on the ports 443 and
// 10250. The other defaults are for 100,000 nodes.
package options
