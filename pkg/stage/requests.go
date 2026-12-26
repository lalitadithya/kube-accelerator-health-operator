package stage

import (
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// AddRequests returns stored with each request of added: a higher count of a stored key in place, else at the end.
func AddRequests(stored, added []incidentv1alpha1.StageRequest) []incidentv1alpha1.StageRequest {
	requests := slices.Clone(stored)

	for _, request := range added {
		storedIndex := slices.IndexFunc(requests, func(storedRequest incidentv1alpha1.StageRequest) bool {
			return sameImpact(storedRequest, request)
		})

		switch {
		case storedIndex < 0:
			requests = append(requests, request)
		case request.ReopenCount > requests[storedIndex].ReopenCount:
			requests[storedIndex] = request
		}
	}

	return requests
}

// sameImpact reports whether two requests are of one kind on one impact: the type, the entry type and the impact key.
func sameImpact(request, otherRequest incidentv1alpha1.StageRequest) bool {
	return request.Type == otherRequest.Type &&
		request.IncidentType == otherRequest.IncidentType &&
		request.Agent == otherRequest.Agent &&
		request.Entity == otherRequest.Entity &&
		request.Reason == otherRequest.Reason
}
