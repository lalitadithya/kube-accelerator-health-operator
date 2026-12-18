// Package install adds the API of the apiserver to a scheme.
package install

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	pipelinev1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Install adds the internal version and each served version of the API of
// the apiserver to scheme, with their conversions and defaults. The first
// version in the priority is the preferred version of the group.
//
// The API also has the Go types of the Incidents of the CRDs, which the
// apiserver can serve. They are the internal version and v1alpha1, so a
// conversion between the two only sets the kind, and keeps each field.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/install/install.go: Install
func Install(scheme *runtime.Scheme) {
	utilruntime.Must(apiserver.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	for _, version := range []schema.GroupVersion{apiserver.SchemeGroupVersion, v1alpha1.SchemeGroupVersion} {
		scheme.AddKnownTypes(version, &pipelinev1alpha1.Incident{}, &pipelinev1alpha1.IncidentList{})
	}

	utilruntime.Must(scheme.SetVersionPriority(v1alpha1.SchemeGroupVersion))
}
