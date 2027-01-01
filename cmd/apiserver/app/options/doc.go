// Package options holds the apiserver flags and options.
//
// --mongodb-uri-file selects MongoDB as the database, and --postgresql-uri-file PostgreSQL: one at most.
// --incidents-storage and --history-storage put the Incidents and IncidentReports there, with the API of their CRDs.
// PostgreSQL keeps only the IncidentReports. Incidents in the database need their history there too; a database
// needs a resource. With no database, the apiserver serves no API group. Connection strings can hold credentials, so
// they come from files, such as Secret keys.
// --postgresql-sslmode has no default: allow and prefer can fall back to no TLS, which must be a choice.
//
// The apiserver has no generic storage options, admission, priority and fairness, or profiles. The kube-apiserver
// applies its priority and fairness, but no admission: RBAC and the Go checks guard the resources. The authorization
// allows the preflight webhook path, which the kube-apiserver calls with no credentials.
//
// --audit-policy-file and --audit-log-path turn on the audit of the incident gRPC API and the served API group.
//
// The feature gate DetectCacheInconsistency stays on: the watch cache compares its object digest with the storage.
//
// The secure port is 10250: some managed clusters let the control plane reach pods only on ports 443 and 10250. The
// other defaults are for 100,000 nodes.
package options
