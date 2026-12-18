// Package v1alpha1 contains the v1alpha1 API of the accelerator health
// pipeline.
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
