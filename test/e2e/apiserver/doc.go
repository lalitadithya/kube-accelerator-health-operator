//go:build e2e

// Package apiserver holds the end-to-end tests of the apiserver that a user sees: kubectl, the watch of the reports,
// and a refusal of the incident gRPC API.
//
// The apiserver serves the Incidents and the IncidentReports of its database, MongoDB or PostgreSQL, through the
// kube-apiserver, as an aggregated API. The chart then has no CRD of them. Else they are custom resources. In the
// history mode, only the IncidentReports are in the database. The specs need no policy and no KWOK node, so the suite
// does not call framework.Setup and no controller starts again.
//
// The reports stay after a run, so each report of a spec has its run in a measurement. A report that a spec creates
// also has its run in a label.
//
// The kube-apiserver authorizes a request, and for a resource of the database the apiserver authorizes it again with
// a SubjectAccessReview. The chart binds its writer ClusterRole to no one, and adds the read and the watch of the
// reports to the ClusterRole view.
//
// The spec of the incident gRPC API sends the token of a pod of the health check client. Its report names another
// node, so it changes no Incident. The spec of the watch reports an INFO incident, which changes no Incident.
package apiserver
