package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupName is the API group of the apiserver.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: GroupName
const GroupName = "apiserver.accelerator-health.node.x-k8s.io"

// SchemeGroupVersion is the group and the version of the types of this
// package.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: SchemeGroupVersion
var SchemeGroupVersion = schema.GroupVersion{Group: GroupName, Version: "v1alpha1"}

var (
	// SchemeBuilder adds the types, the conversions and the defaults of this
	// version to a scheme. The generated conversions add themselves to it.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: SchemeBuilder
	SchemeBuilder      runtime.SchemeBuilder
	localSchemeBuilder = &SchemeBuilder

	// AddToScheme adds this version to a scheme.
	// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: AddToScheme
	AddToScheme = localSchemeBuilder.AddToScheme
)

// init adds the types and the generated defaults. No field has a default
// yet: a SetDefaults_ function that a later version adds takes effect with
// no other change.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: init
func init() {
	localSchemeBuilder.Register(addKnownTypes, RegisterDefaults)
}

// addKnownTypes adds the types of this version to scheme, with the options
// of get and list.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/v1alpha1/register.go: addKnownTypes
func addKnownTypes(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(SchemeGroupVersion,
		&IncidentReport{},
		&IncidentReportList{},
	)
	metav1.AddToGroupVersion(scheme, SchemeGroupVersion)

	return nil
}
