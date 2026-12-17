// Package install adds the API of the library to a scheme.
package install

import (
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/v1alpha1"
)

// Install adds the internal version and each served version of the API of
// the library to scheme, with their conversions and defaults. The first
// version in the priority is the preferred version of the group.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/install/install.go: Install
func Install(scheme *runtime.Scheme) {
	utilruntime.Must(library.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	utilruntime.Must(scheme.SetVersionPriority(v1alpha1.SchemeGroupVersion))
}
