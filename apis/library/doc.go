// Package library is the internal version of the API of the library. The
// server code of the library uses this version. The versions of the API that
// clients use are in the packages under this package. The library serves the
// IncidentReports as an aggregated API, so the API has no CRD.
// +k8s:deepcopy-gen=package
// +kubebuilder:skip
// +groupName=library.accelerator-health.node.x-k8s.io
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/doc.go: wardle
package library
