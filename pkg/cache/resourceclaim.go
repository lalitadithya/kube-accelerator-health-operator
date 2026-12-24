package cache

import (
	"fmt"
	"slices"

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// resourceClaimTransform keeps of a ResourceClaim the fields that any controller reads.
// NVSentinel: node-drainer/pkg/informers/informers.go: resourceClaimTransform
func resourceClaimTransform(obj any) (any, error) {
	claim, ok := obj.(*resourcev1.ResourceClaim)
	if !ok {
		return nil, fmt.Errorf("expected a ResourceClaim, got %T", obj)
	}

	// needed by drainer: the identity, the DeviceClasses of the requests, and the request and driver of each result
	return &resourcev1.ResourceClaim{
		TypeMeta: claim.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            claim.Name,
			Namespace:       claim.Namespace,
			UID:             claim.UID,
			ResourceVersion: claim.ResourceVersion,
		},
		Spec: resourcev1.ResourceClaimSpec{
			Devices: resourcev1.DeviceClaim{
				Requests: trimClaimRequests(claim.Spec.Devices.Requests),
			},
		},
		Status: resourcev1.ResourceClaimStatus{Allocation: trimClaimAllocation(claim.Status.Allocation)},
	}, nil
}

// trimClaimRequests keeps only the DeviceClasses of the requests and their sub-requests.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimClaimRequests
func trimClaimRequests(requests []resourcev1.DeviceRequest) []resourcev1.DeviceRequest {
	cached := make([]resourcev1.DeviceRequest, len(requests))

	for idx, request := range requests {
		if request.Exactly != nil {
			cached[idx].Exactly = &resourcev1.ExactDeviceRequest{DeviceClassName: request.Exactly.DeviceClassName}
		}

		if len(request.FirstAvailable) > 0 {
			cached[idx].FirstAvailable = make([]resourcev1.DeviceSubRequest, len(request.FirstAvailable))
			for subIdx, subRequest := range request.FirstAvailable {
				cached[idx].FirstAvailable[subIdx].DeviceClassName = subRequest.DeviceClassName
			}
		}
	}

	return cached
}

// trimClaimAllocation keeps one result for each request and driver, and nil with no allocation.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimClaimAllocation
func trimClaimAllocation(allocation *resourcev1.AllocationResult) *resourcev1.AllocationResult {
	if allocation == nil {
		return nil
	}

	var results []resourcev1.DeviceRequestAllocationResult

	for _, result := range allocation.Devices.Results {
		alreadyKept := slices.ContainsFunc(results, func(kept resourcev1.DeviceRequestAllocationResult) bool {
			return kept.Request == result.Request && kept.Driver == result.Driver
		})
		if !alreadyKept {
			results = append(results, resourcev1.DeviceRequestAllocationResult{
				Request: result.Request,
				Driver:  result.Driver,
			})
		}
	}

	return &resourcev1.AllocationResult{Devices: resourcev1.DeviceAllocationResult{Results: results}}
}
