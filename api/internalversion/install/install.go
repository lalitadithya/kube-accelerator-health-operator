// Package install adds the API of the apiserver to a scheme.
package install

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Install adds the internal version and each served version of the API of
// the apiserver to scheme. The first version in the priority is the preferred
// version of the group.
//
// Each Go type is the internal version and v1alpha1. The IncidentReports, and
// the Incidents that the apiserver can serve, use the types of v1alpha1: the
// Incidents use the types of their CRD. Thus a conversion between the two
// versions only sets the kind, and keeps each field.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/install/install.go: Install
func Install(scheme *runtime.Scheme) {
	utilruntime.Must(v1alpha1.AddIncidentReportsToScheme(scheme))

	scheme.AddKnownTypes(internalversion.SchemeGroupVersion, &v1alpha1.IncidentReport{}, &v1alpha1.IncidentReportList{})

	for _, version := range []schema.GroupVersion{internalversion.SchemeGroupVersion, v1alpha1.APIGroupVersion} {
		scheme.AddKnownTypes(version, &v1alpha1.Incident{}, &v1alpha1.IncidentList{})
	}

	utilruntime.Must(scheme.SetVersionPriority(v1alpha1.APIGroupVersion))
}
