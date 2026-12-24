package kubeclient

import (
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// NewScheme returns the scheme of the clients; fromAPIServer puts the Incidents in the API group of the apiserver.
func NewScheme(fromAPIServer bool) *runtime.Scheme {
	served := incidentv1alpha1.GroupVersion
	if fromAPIServer {
		served = incidentv1alpha1.APIGroupVersion
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	incidentv1alpha1.AddToSchemeWithServedIn(scheme, served)

	return scheme
}
