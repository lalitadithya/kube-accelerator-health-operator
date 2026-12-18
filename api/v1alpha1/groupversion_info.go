// Package v1alpha1 contains the v1alpha1 API of the accelerator health pipeline, in two API groups. The custom
// resources, such as the Incident and the policies, are in the group of GroupVersion. The apiserver serves the
// IncidentReports as an aggregated API, in the group of APIGroupVersion. "make crds" makes a CRD for each kind of
// GroupVersion, and "make apiserver-gen" makes the deepcopy functions and the OpenAPI definitions of all the types.
// +kubebuilder:object:generate=true
// +groupName=accelerator-health.node.x-k8s.io
package v1alpha1

// NVSentinel: store-client/api/v1alpha1/groupversion_info.go

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// NVSentinel: store-client/api/v1alpha1/groupversion_info.go: GroupVersion
var (
	// GroupVersion is the group and the version of the API. The group is
	// under node.x-k8s.io, because SIG Node sponsors the project.
	GroupVersion = schema.GroupVersion{Group: "accelerator-health.node.x-k8s.io", Version: "v1alpha1"}

	// SchemeBuilder adds the API types to a scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the API types to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// NVSentinel: store-client/api/v1alpha1/groupversion_info.go: addKnownTypes
func addKnownTypes(scheme *runtime.Scheme) error {
	return AddToSchemeWithIncidentsIn(scheme, GroupVersion)
}

// AddToSchemeWithIncidentsIn adds the API types to scheme, as AddToScheme does. But it adds the Incident and the
// IncidentList in the group and version incidents, such as the API of the apiserver of the pipeline. A scheme has one
// kind for a Go type, so the clients of the scheme then read and write the Incidents of that group.
func AddToSchemeWithIncidentsIn(scheme *runtime.Scheme, incidents schema.GroupVersion) error {
	scheme.AddKnownTypes(incidents, &Incident{}, &IncidentList{})
	scheme.AddKnownTypes(GroupVersion,
		&PipelinePolicy{}, &PipelinePolicyList{},
		&DrainRequest{}, &DrainRequestList{},
		&LifecyclePolicy{}, &LifecyclePolicyList{},
		&RemediationRequest{}, &RemediationRequestList{},
		&ValidationTest{}, &ValidationTestList{},
		&ValidationRequest{}, &ValidationRequestList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	if incidents != GroupVersion {
		metav1.AddToGroupVersion(scheme, incidents)
	}

	return nil
}

// APIGroupName is the API group of the apiserver. An APIService claims a whole
// group and version, so the apiserver has its own group. The CRDs of the
// pipeline are in the group of GroupVersion.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: GroupName
const APIGroupName = "api.accelerator-health.node.x-k8s.io"

// APIGroupVersion is the group and the version of the API of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: SchemeGroupVersion
var APIGroupVersion = schema.GroupVersion{Group: APIGroupName, Version: "v1alpha1"}

// AddIncidentReportsToScheme adds the IncidentReport and the
// IncidentReportList to scheme, in APIGroupVersion, with the options of get
// and list. The version has no conversions and no defaults.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: addKnownTypes
func AddIncidentReportsToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(APIGroupVersion, &IncidentReport{}, &IncidentReportList{})
	metav1.AddToGroupVersion(scheme, APIGroupVersion)

	return nil
}
