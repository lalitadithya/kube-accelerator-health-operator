// Package apiserver is the internal version of the API of the apiserver. The
// server code of the apiserver uses this version. The versions of the API that
// clients use are in the packages under this package. The apiserver serves the
// IncidentReports as an aggregated API, so the API has no CRD.
// +k8s:deepcopy-gen=package
// +kubebuilder:skip
// +groupName=apiserver.accelerator-health.node.x-k8s.io
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/doc.go: wardle
package apiserver
