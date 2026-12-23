// Package options holds the flags and the options of the apiserver.
//
// With --mongodb-uri-file, the apiserver is in the MongoDB mode. It serves the Incidents, their status and the
// IncidentReports from MongoDB, with the semantics of their CRDs. Else it is in the CRD mode, and serves no API group.
// The connection string can hold credentials, so it comes from a file, such as a key of a Secret.
//
// The apiserver is an aggregated API server with no etcd, no admission, no priority and fairness, and no profiles. The
// kube-apiserver applies priority and fairness, and runs no admission for an aggregated API. The storage checks each
// new report. The authorization allows the path of the preflight webhook: the kube-apiserver calls it with no
// credentials.
//
// --audit-policy-file and --audit-log-path turn on the audit of the incident gRPC API, and of the API of the MongoDB
// mode.
//
// The feature gate DetectCacheInconsistency stays on: the watch cache compares a digest of its objects with the
// storage.
//
// The secure port is 10250, as for metrics-server. Some managed clusters let the control plane get to the pods only on
// the ports 443 and 10250. The other defaults are for 100,000 nodes.
package options
