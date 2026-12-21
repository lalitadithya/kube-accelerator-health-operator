package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
)

var _ = Describe("The transform of the ResourceClaims, which the drains read", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_FullClaim_RetainsDrainFieldsOnly
	It("keeps only the identity, the DeviceClasses, and the request and driver of each result, needed by drainer",
		func() {
			claim := &resourcev1.ResourceClaim{
				TypeMeta: metav1.TypeMeta{Kind: "ResourceClaim", APIVersion: "resource.k8s.io/v1"},
				ObjectMeta: metav1.ObjectMeta{
					Name:            "gpu-claim",
					Namespace:       "workload",
					UID:             types.UID("claim-uid"),
					ResourceVersion: "7",
					Labels:          map[string]string{"app": "train"},
					Annotations:     map[string]string{"note": "dropped"},
					ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kube-scheduler"}},
				},
				Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{
						{
							Name: "gpu",
							Exactly: &resourcev1.ExactDeviceRequest{
								DeviceClassName: "gpu.nvidia.com",
								Count:           2,
								Selectors: []resourcev1.DeviceSelector{
									{CEL: &resourcev1.CELDeviceSelector{Expression: "true"}},
								},
							},
						},
						{
							Name: "fallback",
							FirstAvailable: []resourcev1.DeviceSubRequest{
								{Name: "nic", DeviceClassName: "nic.example.com", Count: 1},
								{Name: "gpu", DeviceClassName: "gpu.nvidia.com", Count: 1},
							},
						},
					},
					Config: []resourcev1.DeviceClaimConfiguration{{Requests: []string{"gpu"}}},
				}},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{
							{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
							{Request: "fallback/nic", Driver: "nic.example.com", Pool: "node-a", Device: "nic-0"},
						}},
						NodeSelector: &corev1.NodeSelector{},
					},
					ReservedFor: []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: "train-0"}},
					Devices: []resourcev1.AllocatedDeviceStatus{
						{Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
					},
				},
			}

			transformed, err := resourceClaimTransform(claim)
			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).NotTo(BeIdenticalTo(claim))
			Expect(transformed).To(Equal(&resourcev1.ResourceClaim{
				TypeMeta: metav1.TypeMeta{Kind: "ResourceClaim", APIVersion: "resource.k8s.io/v1"},
				ObjectMeta: metav1.ObjectMeta{
					Name:            "gpu-claim",
					Namespace:       "workload",
					UID:             types.UID("claim-uid"),
					ResourceVersion: "7",
				},
				Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{
						{Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"}},
						{FirstAvailable: []resourcev1.DeviceSubRequest{
							{DeviceClassName: "nic.example.com"},
							{DeviceClassName: "gpu.nvidia.com"},
						}},
					},
				}},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{
							{Request: "gpu", Driver: "gpu.nvidia.com"},
							{Request: "fallback/nic", Driver: "nic.example.com"},
						}},
					},
				},
			}))
		})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_UnallocatedClaim_KeepsAllocationNil
	It("keeps a claim that is not allocated unallocated", func() {
		claim := &resourcev1.ResourceClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: "workload"},
			Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: []resourcev1.DeviceRequest{{
				Name:    "gpu",
				Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
			}}}},
		}

		transformed, err := resourceClaimTransform(claim)
		Expect(err).NotTo(HaveOccurred())

		cached, ok := transformed.(*resourcev1.ResourceClaim)
		Expect(ok).To(BeTrue())
		Expect(cached.Status.Allocation).To(BeNil(), "an unallocated claim must stay unallocated in the cache")
		Expect(cached.Spec.Devices.Requests).To(Equal([]resourcev1.DeviceRequest{{
			Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
		}}))
	})
})

var _ = Describe("The ResourceClaim transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*resourcev1.ResourceClaim) any) {
			claim := &resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-claim", Namespace: "workload", UID: "claim-uid",
					ResourceVersion: "7"},
				Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: []resourcev1.DeviceRequest{
					{Name: "gpu", Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"}},
				}}},
				Status: resourcev1.ResourceClaimStatus{Allocation: &resourcev1.AllocationResult{
					Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{
						{Request: "gpu", Driver: "gpu.nvidia.com", Pool: "node-a", Device: "gpu-0"},
					}},
				}},
			}

			cached, err := resourceClaimTransform(claim.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*resourcev1.ResourceClaim))).To(Equal(field(claim)))
		},
		Entry("the identity, needed by drainer", func(c *resourcev1.ResourceClaim) any {
			return []any{c.Name, c.Namespace, c.UID, c.ResourceVersion}
		}),
		Entry("the DeviceClass of each request, needed by drainer", func(c *resourcev1.ResourceClaim) any {
			return c.Spec.Devices.Requests[0].Exactly.DeviceClassName
		}),
		Entry("the request and the driver of each result, needed by drainer", func(c *resourcev1.ResourceClaim) any {
			result := c.Status.Allocation.Devices.Results[0]

			return []any{result.Request, result.Driver}
		}),
	)

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestInformerTransformsPassThroughUnknownObjects
	It("passes through an object that is not a ResourceClaim", func() {
		tombstone := toolscache.DeletedFinalStateUnknown{Key: "workload/claim"}

		transformed, err := resourceClaimTransform(tombstone)
		Expect(err).NotTo(HaveOccurred())
		Expect(transformed).To(Equal(tombstone))
	})
})
