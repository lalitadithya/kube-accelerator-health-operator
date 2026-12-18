package internalversion

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// SchemeGroupVersion is the group and the internal version of the API. The
// server decodes a request to this version.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/register.go: SchemeGroupVersion
var SchemeGroupVersion = schema.GroupVersion{Group: v1alpha1.APIGroupName, Version: runtime.APIVersionInternal}

// IncidentReportsResource is the group and the resource of the
// IncidentReports, as the errors of the API name them.
var IncidentReportsResource = SchemeGroupVersion.WithResource("incidentreports").GroupResource()
