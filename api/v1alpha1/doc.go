// openapi-gen of k8s.io/kube-openapi reads the tags of a package only in its doc.go. The apiserver serves the
// IncidentReports, and it can serve the Incidents in its own group. Its server-side apply needs the OpenAPI models of
// their Go types, and "make apiserver-gen" makes them. The model names follow the groups: the reversed group, the
// version and the name of the type. The types of the IncidentReports set the model package of their group in a tag.
//
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.v1alpha1

package v1alpha1
