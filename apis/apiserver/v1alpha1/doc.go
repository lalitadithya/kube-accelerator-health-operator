// Package v1alpha1 is the version v1alpha1 of the API of the apiserver. The
// apiserver serves it as the aggregated API
// apiserver.accelerator-health.node.x-k8s.io/v1alpha1. The API has no CRD:
// "make crds" skips this package, and "make apiserver-gen" makes the
// conversions, the defaults and the OpenAPI definitions.
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.apiserver.v1alpha1
// +k8s:deepcopy-gen=package
// +k8s:conversion-gen=github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver
// +k8s:defaulter-gen=TypeMeta
// +kubebuilder:skip
// +groupName=apiserver.accelerator-health.node.x-k8s.io
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/doc.go: v1alpha1
package v1alpha1
