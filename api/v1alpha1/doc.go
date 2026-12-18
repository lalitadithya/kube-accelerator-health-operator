// openapi-gen of k8s.io/kube-openapi reads the tags of a package only in its doc.go. The apiserver can serve the
// Incidents and the IncidentReports in its own group. Its server-side apply needs the OpenAPI models of their Go types,
// and "make apiserver-gen" makes them. The model name of a type is the reversed group of the CRDs, the version and the
// name of the type, in both groups.
//
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.v1alpha1

package v1alpha1
