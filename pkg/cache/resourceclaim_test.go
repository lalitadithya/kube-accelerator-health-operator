package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

var _ = Describe("The transform of the ResourceClaims, which the drains read", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_FullClaim_RetainsDrainFieldsOnly
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestResourceClaimTransform_UnallocatedClaim_KeepsAllocationNil
	It("keeps only the identity, the DeviceClasses, and the request and driver of each result, needed by drainer, and "+
		"keeps a claim that is not allocated unallocated",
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
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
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
									{
										Name:            "nic",
										DeviceClassName: "nic.example.com",
										Count:           1,
									},
									{
										Name:            "gpu",
										DeviceClassName: "gpu.nvidia.com",
										Count:           1,
									},
								},
							},
						},
						Config: []resourcev1.DeviceClaimConfiguration{{Requests: []string{"gpu"}}},
					},
				},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{
							Results: []resourcev1.DeviceRequestAllocationResult{
								{
									Request: "gpu",
									Driver:  "gpu.nvidia.com",
									Pool:    "node-a",
									Device:  "gpu-0",
								},
								{
									Request: "fallback/nic",
									Driver:  "nic.example.com",
									Pool:    "node-a",
									Device:  "nic-0",
								},
							},
						},
						NodeSelector: &corev1.NodeSelector{},
					},
					ReservedFor: []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: "train-0"}},
					Devices: []resourcev1.AllocatedDeviceStatus{
						{
							Driver: "gpu.nvidia.com",
							Pool:   "node-a",
							Device: "gpu-0",
						},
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
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
						Requests: []resourcev1.DeviceRequest{
							{Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"}},
							{
								FirstAvailable: []resourcev1.DeviceSubRequest{
									{DeviceClassName: "nic.example.com"},
									{DeviceClassName: "gpu.nvidia.com"},
								},
							},
						},
					},
				},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{
							Results: []resourcev1.DeviceRequestAllocationResult{
								{Request: "gpu", Driver: "gpu.nvidia.com"},
								{Request: "fallback/nic", Driver: "nic.example.com"},
							},
						},
					},
				},
			}))

			pending := &resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: "workload"},
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
						Requests: []resourcev1.DeviceRequest{{
							Name:    "gpu",
							Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
						}},
					},
				},
			}

			transformed, err = resourceClaimTransform(pending)
			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(&resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: "workload"},
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
						Requests: []resourcev1.DeviceRequest{{
							Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
						}},
					},
				},
			}), "an unallocated claim must stay unallocated in the cache")
		})

	It("keeps one result for each request and driver of a claim of 8 GPUs, as the drainer reads only these two fields",
		func() {
			var results []resourcev1.DeviceRequestAllocationResult
			for _, device := range []string{"gpu-0", "gpu-1", "gpu-2", "gpu-3", "gpu-4", "gpu-5", "gpu-6", "gpu-7"} {
				results = append(results, resourcev1.DeviceRequestAllocationResult{
					Request: "gpus",
					Driver:  "gpu.nvidia.com",
					Pool:    "node-a",
					Device:  device,
				})
			}

			results = append(results, resourcev1.DeviceRequestAllocationResult{
				Request: "gpus",
				Driver:  "nic.example.com",
				Pool:    "node-a",
				Device:  "nic-0",
			})

			claim := &resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "train-0-gpus",
					Namespace:       "workload",
					UID:             "claim-uid",
					ResourceVersion: "9",
				},
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
						Requests: []resourcev1.DeviceRequest{{
							Name:    "gpus",
							Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com", Count: 8},
						}},
					},
				},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{Results: results},
					},
				},
			}

			transformed, err := resourceClaimTransform(claim)
			Expect(err).NotTo(HaveOccurred())
			Expect(transformed).To(Equal(&resourcev1.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "train-0-gpus",
					Namespace:       "workload",
					UID:             "claim-uid",
					ResourceVersion: "9",
				},
				Spec: resourcev1.ResourceClaimSpec{
					Devices: resourcev1.DeviceClaim{
						Requests: []resourcev1.DeviceRequest{{
							Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.nvidia.com"},
						}},
					},
				},
				Status: resourcev1.ResourceClaimStatus{
					Allocation: &resourcev1.AllocationResult{
						Devices: resourcev1.DeviceAllocationResult{
							Results: []resourcev1.DeviceRequestAllocationResult{
								{Request: "gpus", Driver: "gpu.nvidia.com"},
								{Request: "gpus", Driver: "nic.example.com"},
							},
						},
					},
				},
			}))
		})
})
