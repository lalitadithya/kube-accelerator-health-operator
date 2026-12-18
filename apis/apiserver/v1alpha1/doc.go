// Package v1alpha1 is the version v1alpha1 of the API of the apiserver. The
// apiserver serves it as the aggregated API
// apiserver.accelerator-health.node.x-k8s.io/v1alpha1. Its Go types are also
// the internal version of the API, as the Go types of the Incidents are. The
// API has no CRD: "make crds" skips this package, and "make apiserver-gen"
// makes the deepcopy functions and the OpenAPI definitions.
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.apiserver.v1alpha1
// +k8s:deepcopy-gen=package
// +kubebuilder:skip
// +groupName=apiserver.accelerator-health.node.x-k8s.io
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/doc.go: v1alpha1
package v1alpha1
