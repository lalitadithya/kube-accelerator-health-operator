package apiserver

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupName is the API group of the apiserver. An APIService claims a whole
// group and version, so the apiserver has its own group. The CRDs of the
// pipeline are in accelerator-health.node.x-k8s.io.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/register.go: GroupName
const GroupName = "apiserver.accelerator-health.node.x-k8s.io"

// SchemeGroupVersion is the group and the internal version of the API. The
// server decodes a request to this version.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/register.go: SchemeGroupVersion
var SchemeGroupVersion = schema.GroupVersion{Group: GroupName, Version: runtime.APIVersionInternal}

// IncidentReportsResource is the group and the resource of the
// IncidentReports, as the errors of the API name them.
var IncidentReportsResource = SchemeGroupVersion.WithResource("incidentreports").GroupResource()
