package install

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Install adds the internal version and each served version of the API of the apiserver to scheme.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/install/install.go: Install
func Install(scheme *runtime.Scheme) {
	for _, version := range []schema.GroupVersion{internalversion.SchemeGroupVersion, incidentv1alpha1.APIGroupVersion} {
		incidentv1alpha1.AddServedTypes(scheme, version)
	}

	metav1.AddToGroupVersion(scheme, incidentv1alpha1.APIGroupVersion)
	utilruntime.Must(scheme.SetVersionPriority(incidentv1alpha1.APIGroupVersion))
}
