package internalversion

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// SchemeGroupVersion is the group and the internal version of the API.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/register.go: SchemeGroupVersion
var SchemeGroupVersion = schema.GroupVersion{Group: incidentv1alpha1.APIGroupName, Version: runtime.APIVersionInternal}
