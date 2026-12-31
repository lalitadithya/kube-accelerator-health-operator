package kubeclient

import (
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// createAttempts is the number of creates of ApplyControlled: the object can go between a create and a read.
const createAttempts = 2

// Object is a client.Object that copies itself into another object of its type, as the generated DeepCopyInto does.
type Object[T any] interface {
	client.Object
	// DeepCopyInto copies the object into another object of its type.
	DeepCopyInto(T)
}

// apiGroupPath starts the path of each request of the API group of the apiserver, but not of the discovery of /apis.
const apiGroupPath = "/apis/" + incidentv1alpha1.APIGroupName + "/"
