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
	scheme.AddKnownTypes(GroupVersion,
		&Incident{}, &IncidentList{},
		&QuarantinePolicy{}, &QuarantinePolicyList{},
		&DrainPolicy{}, &DrainPolicyList{},
		&DrainRequest{}, &DrainRequestList{},
		&RemediationPolicy{}, &RemediationPolicyList{},
		&LifecyclePolicy{}, &LifecyclePolicyList{},
		&RemediationRequest{}, &RemediationRequestList{},
		&ValidationTest{}, &ValidationTestList{},
		&ValidationRequest{}, &ValidationRequestList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)

	return nil
}
