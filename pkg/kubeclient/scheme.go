package kubeclient

import (
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// NewScheme returns the scheme of the clients of the pipeline: the types of client-go and of the API of the pipeline.
// With fromAPIServer, the Incidents and the IncidentReports are in the API group of the apiserver, so the clients
// read, write and watch them there. The other types stay in the group of the CRDs. A client of the kube-apiserver then
// gets them through the APIService, and the loopback client of the apiserver gets them directly.
func NewScheme(fromAPIServer bool) *runtime.Scheme {
	served := v1alpha1.GroupVersion
	if fromAPIServer {
		served = v1alpha1.APIGroupVersion
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToSchemeWithServedIn(scheme, served))

	return scheme
}
