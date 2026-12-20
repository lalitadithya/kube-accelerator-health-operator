//go:build e2e

// Package apiserver holds the end-to-end tests of the apiserver: the IncidentReports and the Incidents of the mode
// through the kube-apiserver, the incident gRPC API, and the replicas.
//
// In the MongoDB mode, the apiserver serves the Incidents and the IncidentReports through the kube-apiserver, as an
// aggregated API. The chart then has no CRD of them. In the CRD mode, they are custom resources. The specs need no
// policy and no KWOK node, so the suite does not call framework.Setup and no controller starts again.
//
// The specs check what kubectl reads. The reports stay after a run, so each run puts its own ID in a measurement and
// in a label of its reports.
//
// The kube-apiserver authorizes a request, and in the MongoDB mode the apiserver authorizes it again with a
// SubjectAccessReview. The chart binds its writer ClusterRole to no one, and adds the read of the reports to the
// ClusterRole view.
//
// The specs of the incident gRPC API send other tokens than the client of the framework. Their reports end a failure
// that no node has, so they change no Incident.
package apiserver
