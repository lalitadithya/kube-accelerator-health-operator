// Package install adds the API of the apiserver to a scheme.
package install

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Install adds the internal version and each served version of the API of
// the apiserver to scheme, with the options of get and list. The first version
// in the priority is the preferred version of the group.
//
// Each Go type is the internal version and v1alpha1: the Incidents and the
// IncidentReports use the types of their CRDs. Thus a conversion between the
// two versions only sets the kind, and keeps each field. The version has no
// conversions and no defaults.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/install/install.go: Install
func Install(scheme *runtime.Scheme) {
	for _, version := range []schema.GroupVersion{internalversion.SchemeGroupVersion, v1alpha1.APIGroupVersion} {
		v1alpha1.AddServedTypes(scheme, version)
	}

	metav1.AddToGroupVersion(scheme, v1alpha1.APIGroupVersion)
	utilruntime.Must(scheme.SetVersionPriority(v1alpha1.APIGroupVersion))
}
