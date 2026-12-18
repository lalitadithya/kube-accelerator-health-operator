package kubeclient

import (
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	apiserverv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// NewScheme returns the scheme of the clients of the pipeline: the types of client-go and of the API of the pipeline.
// With incidentsFromAPIServer, the Incidents are in the API group of the apiserver, so the clients read, write and
// watch them there. The other types stay in the group of the CRDs. The clients still connect to the kube-apiserver,
// which sends the requests of that group to the apiserver.
func NewScheme(incidentsFromAPIServer bool) *runtime.Scheme {
	incidents := v1alpha1.GroupVersion
	if incidentsFromAPIServer {
		incidents = apiserverv1alpha1.SchemeGroupVersion
	}

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToSchemeWithIncidentsIn(scheme, incidents))

	return scheme
}
