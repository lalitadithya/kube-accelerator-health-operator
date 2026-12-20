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
	// GroupVersion is the group and the version of the CRDs of the API.
	GroupVersion = schema.GroupVersion{Group: "accelerator-health.node.x-k8s.io", Version: "v1alpha1"}

	// SchemeBuilder adds the API types to a scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the API types to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

// addKnownTypes adds the API types to scheme, each in the group of the CRDs.
// NVSentinel: store-client/api/v1alpha1/groupversion_info.go: addKnownTypes
func addKnownTypes(scheme *runtime.Scheme) error {
	return AddToSchemeWithServedIn(scheme, GroupVersion)
}

// AddToSchemeWithServedIn adds the API types to scheme, with the Incidents and the IncidentReports in served.
func AddToSchemeWithServedIn(scheme *runtime.Scheme, served schema.GroupVersion) error {
	AddServedTypes(scheme, served)
	scheme.AddKnownTypes(GroupVersion,
		&PipelinePolicy{}, &PipelinePolicyList{},
		&DrainRequest{}, &DrainRequestList{},
		&LifecyclePolicy{}, &LifecyclePolicyList{},
		&RemediationRequest{}, &RemediationRequestList{},
		&ValidationTest{}, &ValidationTestList{},
		&ValidationRequest{}, &ValidationRequestList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	if served != GroupVersion {
		metav1.AddToGroupVersion(scheme, served)
	}

	return nil
}

// AddServedTypes adds the types that the apiserver can serve to scheme, in version: the Incidents and the reports.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: addKnownTypes
func AddServedTypes(scheme *runtime.Scheme, version schema.GroupVersion) {
	scheme.AddKnownTypes(version, &Incident{}, &IncidentList{}, &IncidentReport{}, &IncidentReportList{})
}

// APIGroupName is the API group of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: GroupName
const APIGroupName = "api.accelerator-health.node.x-k8s.io"

// APIGroupVersion is the group and the version of the API of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: SchemeGroupVersion
var APIGroupVersion = schema.GroupVersion{Group: APIGroupName, Version: "v1alpha1"}
