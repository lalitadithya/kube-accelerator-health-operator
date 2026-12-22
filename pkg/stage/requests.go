package stage

import (
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// AddRequests returns stored with each request of added that stored does not have, at the end: the list only grows.
func AddRequests(stored, added []v1alpha1.StageRequest) []v1alpha1.StageRequest {
	requests := slices.Clone(stored)

	for _, request := range added {
		if !slices.Contains(requests, request) {
			requests = append(requests, request)
		}
	}

	return requests
}
