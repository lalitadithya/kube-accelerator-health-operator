package kubeclient

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// apiGroupPath starts the path of each request of the API group of the apiserver, but not of the discovery of /apis.
const apiGroupPath = "/apis/" + incidentv1alpha1.APIGroupName + "/"
