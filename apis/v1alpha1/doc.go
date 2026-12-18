// openapi-gen of k8s.io/kube-openapi reads the tags of a package only in its doc.go. The apiserver can serve the
// Incidents of this API in its own group. Its server-side apply needs the OpenAPI models of their Go types, and
// "make apiserver-gen" makes them. The model names follow the CRDs: the reversed group, the version and the kind.
//
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.v1alpha1

package v1alpha1
