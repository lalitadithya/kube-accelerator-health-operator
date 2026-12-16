package informers

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// gpuKind is the GPU kind of the default configuration of the pod device mapper of NVSentinel: the device plugin of
// NVIDIA, and its DRA driver.
func gpuKind() devices.Kind {
	return devices.Kind{Devices: []devices.Device{
		{ResourceNames: []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"}, ReplicaSeparator: "::"},
		{Driver: "gpu.nvidia.com", DeviceClasses: []string{"gpu.nvidia.com"}, EntityValueAttribute: "uuid"},
	}}
}

// createClaim creates the ResourceClaim name in namespace with requests. A non-nil result allocates the claim with
// it, as the scheduler does.
func createClaim(ctx context.Context, namespace, name string, requests []resourcev1.DeviceRequest,
	result *resourcev1.DeviceRequestAllocationResult) {
	claim := &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{Requests: requests}},
	}
	Expect(env.Client.Create(ctx, claim)).To(Succeed())

	if result == nil {
		return
	}

	claim.Status.Allocation = &resourcev1.AllocationResult{
		Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{*result}},
	}
	Expect(env.Client.Status().Update(ctx, claim)).To(Succeed())
}

// exactly returns a request of one device of deviceClass.
func exactly(name, deviceClass string) []resourcev1.DeviceRequest {
	return []resourcev1.DeviceRequest{{
		Name: name, Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: deviceClass},
	}}
}

// partialPod describes the pod of a row of a partial drain table.
type partialPod struct {
	// annotation is the device annotation of the pod device mapper, or "" for none.
	annotation string
	// limit is a resource name that the container requests, or "" for none.
	limit string
	// limitByDRA is the claim through which a DRA driver serves the limit (status.extendedResourceClaimStatus).
	limitByDRA string
	// claim is a claim of the pod spec.
	claim corev1.PodResourceClaim
	// boundClaim is the claim that status.resourceClaimStatuses binds to the claim; noClaimNeeded binds none.
	boundClaim string
}

// noClaimNeeded binds the claim of the pod to no ResourceClaim, as when the claim needs no generated claim.
const noClaimNeeded = "-"

// createPartialPod creates the pod of a row on its own node, and returns the name of the node.
func createPartialPod(ctx context.Context, namespace string, p partialPod) string {
	nodeName := uniqueName("node")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("pod"), Namespace: namespace},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "workload", Image: "workload:latest"}},
		},
	}

	if p.annotation != "" {
		pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: p.annotation}
	}

	if p.limit != "" {
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceName(p.limit): resource.MustParse("1"),
		}
	}

	if p.claim.Name != "" {
		pod.Spec.ResourceClaims = []corev1.PodResourceClaim{p.claim}
	}

	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(forceDelete, namespace, pod.Name)

	if p.boundClaim == "" && p.limitByDRA == "" {
		return nodeName
	}

	if p.boundClaim != "" {
		claimStatus := corev1.PodResourceClaimStatus{Name: p.claim.Name}
		if p.boundClaim != noClaimNeeded {
			claimStatus.ResourceClaimName = new(p.boundClaim)
		}

		pod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{claimStatus}
	}

	if p.limitByDRA != "" {
		pod.Status.ExtendedResourceClaimStatus = &corev1.PodExtendedResourceClaimStatus{
			RequestMappings: []corev1.ContainerExtendedResourceRequest{{
				ContainerName: "workload", ResourceName: p.limit, RequestName: "container-0-request-0",
			}},
			ResourceClaimName: p.limitByDRA,
		}
	}

	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())

	return nodeName
}

// expectPartialDrain finds the pods of a partial drain of device on the node of the row. A drain that cannot scope
// itself fails with wantErr, and so does its timeout eviction: it waits instead of deleting no pod.
func expectPartialDrain(ctx context.Context, informers *Informers, namespace, nodeName string,
	device v1alpha1.EntitySelector, wantErr string, wantPods int) {
	failed := []v1alpha1.EntitySelector{device}

	pods, err := informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, failed)
	if wantErr == "" {
		Expect(err).NotTo(HaveOccurred())
		Expect(pods).To(HaveLen(wantPods))

		return
	}

	Expect(err).To(MatchError(ContainSubstring(wantErr)))

	err = informers.DeletePodsAfterTimeout(ctx, nodeName, []string{namespace}, time.Nanosecond,
		time.Now().Add(-time.Hour), failed)
	Expect(err).To(MatchError(ContainSubstring("could not check every namespace")),
		"the timeout eviction must wait instead of force-deleting no pod")
}

// missingAnnotation is the error of a pod that requests a device of the kind and has no device annotation.
const missingAnnotation = "is requesting devices but is missing device annotation"

var _ = Describe("The pods of a partial drain", func() {
	// The specs read the pods and the claims from the API server: with no cache, each read sees the last write.

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests
	// The GPU-only drain of the table, with no failed device, is the podScope DevicePods of a DrainPolicy, which the
	// drainer does not support yet: only the partial drain of GPU-1 is ported.
	DescribeTable("of a GPU are the pods whose devices the annotation records, through a device plugin or DRA",
		func(ctx SpecContext, p partialPod, wantErr string, wantPods int) {
			namespace := createNamespace(ctx)

			createClaim(ctx, namespace, "gpu-claim", exactly("device", "gpu.nvidia.com"), nil)
			createClaim(ctx, namespace, "gpu-template-abc12", exactly("device", "gpu.nvidia.com"), nil)
			createClaim(ctx, namespace, "nic-claim", exactly("device", "nic.example.com"), nil)

			// The allocation, not the requested DeviceClasses, decides which driver the pod uses.
			createClaim(ctx, namespace, "fallback-nic-allocated", []resourcev1.DeviceRequest{{
				Name: "device", FirstAvailable: []resourcev1.DeviceSubRequest{
					{Name: "nic", DeviceClassName: "nic.example.com",
						AllocationMode: resourcev1.DeviceAllocationModeExactCount, Count: 1},
					{Name: "gpu", DeviceClassName: "gpu.nvidia.com",
						AllocationMode: resourcev1.DeviceAllocationModeExactCount, Count: 1},
				},
			}}, &resourcev1.DeviceRequestAllocationResult{
				Request: "device/nic", Driver: "nic.example.com", Pool: "node-0", Device: "nic-0",
			})
			createClaim(ctx, namespace, "gpu-allocated", exactly("device", "gpu.nvidia.com"),
				&resourcev1.DeviceRequestAllocationResult{
					Request: "device", Driver: "gpu.nvidia.com", Pool: "node-0", Device: "gpu-0",
				})
			// The claims that the scheduler generates for a GPU limit that a DRA driver serves.
			createClaim(ctx, namespace, "extended-gpu-allocated", exactly("container-0-request-0", "gpu.nvidia.com"),
				&resourcev1.DeviceRequestAllocationResult{
					Request: "container-0-request-0", Driver: "gpu.nvidia.com", Pool: "node-0", Device: "gpu-0",
				})
			createClaim(ctx, namespace, "extended-other-driver-allocated",
				exactly("container-0-request-0", "gpu.nvidia.com"),
				&resourcev1.DeviceRequestAllocationResult{
					Request: "container-0-request-0", Driver: "other.example.com", Pool: "node-0", Device: "gpu-0",
				})

			nodeName := createPartialPod(ctx, namespace, p)
			informers := NewInformers(env.Client, env.Clientset, devices.Kinds{"GPU": gpuKind()})

			expectPartialDrain(ctx, informers, namespace, nodeName,
				v1alpha1.EntitySelector{Kind: "GPU", Match: "GPU-1"}, wantErr, wantPods)
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU claim fails partial drain
		Entry("an unannotated pod with a GPU claim fails the drain",
			partialPod{claim: corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("gpu-claim")}},
			missingAnnotation, 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with generated GPU claim fails partial drain without reading the template
		Entry("an unannotated pod with a generated GPU claim fails the drain without reading the template",
			partialPod{
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimTemplateName: new("deleted-template")},
				boundClaim: "gpu-template-abc12",
			}, missingAnnotation, 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with template claim but no bound claim fails closed
		Entry("an unannotated pod with a template claim and no bound claim fails closed",
			partialPod{claim: corev1.PodResourceClaim{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")}},
			"no ResourceClaim is bound", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with non-GPU claim is not a GPU pod
		Entry("an unannotated pod with a claim of another device is not a GPU pod",
			partialPod{claim: corev1.PodResourceClaim{Name: "nic", ResourceClaimName: new("nic-claim")}}, "", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with missing claim fails closed
		Entry("an unannotated pod with a missing claim fails closed",
			partialPod{claim: corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("missing-claim")}},
			"not found", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod with an entry for every DRA driver is drained without reading its claim
		Entry("an annotated pod with an entry for every DRA driver is drained without a read of its claim",
			partialPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("missing-claim")},
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod without a DRA driver entry fails closed on a missing claim
		Entry("an annotated pod with no entry for the DRA driver fails closed on a missing claim",
			partialPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("missing-claim")},
			}, "not found", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU claim has no annotation entry fails partial drain
		Entry("an annotated pod whose GPU claim has no annotation entry fails the drain",
			partialPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-0"]}}`,
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("gpu-claim")},
			}, "is requesting DeviceClass gpu.nvidia.com of DRA driver gpu.nvidia.com but its device annotation "+
				"has no entry for it", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose claim was allocated a non-GPU alternative is drained
		Entry("an annotated pod whose claim was allocated another device than a GPU is drained",
			partialPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				claim:      corev1.PodResourceClaim{Name: "fallback", ResourceClaimName: new("fallback-nic-allocated")},
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose allocated GPU claim has no annotation entry fails partial drain
		Entry("an annotated pod whose allocated GPU claim has no annotation entry fails the drain",
			partialPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-0"]}}`,
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimName: new("gpu-allocated")},
			}, "is requesting a device of DRA driver gpu.nvidia.com but its device annotation has no entry for it", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit has no annotation entry fails partial drain
		Entry("an annotated pod whose GPU limit has no annotation entry fails the drain",
			partialPod{annotation: `{"devices":{"gpu.nvidia.com":["GPU-0"]}}`, limit: "nvidia.com/gpu"},
			"is requesting resource nvidia.com/gpu but its device annotation has no entry for it", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit a DRA driver serves is drained through the driver entry
		Entry("an annotated pod whose GPU limit a DRA driver serves is drained through the entry of the driver",
			partialPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				limitByDRA: "extended-gpu-allocated",
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit a DRA driver serves fails partial drain without a driver entry
		Entry("an annotated pod whose GPU limit a DRA driver serves fails the drain with no entry for the driver",
			partialPod{
				annotation: `{"devices":{"example.com/other":["X-1"]}}`,
				limit:      "nvidia.com/gpu",
				limitByDRA: "extended-gpu-allocated",
			}, "is requesting resource nvidia.com/gpu through DRA driver gpu.nvidia.com but its device annotation "+
				"has no entry for it", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit an unlisted DRA driver serves fails partial drain
		Entry("an annotated pod whose GPU limit a driver that the kind does not list serves fails the drain",
			partialPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				limitByDRA: "extended-other-driver-allocated",
			}, "resource nvidia.com/gpu is served by DRA driver other.example.com, which the device kind does not "+
				"list", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose GPU limit an unlisted DRA driver serves fails partial drain with that driver entry
		Entry("an annotated pod whose GPU limit an unlisted driver serves fails the drain with an entry of that "+
			"driver",
			partialPod{
				annotation: `{"devices":{"other.example.com":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				limitByDRA: "extended-other-driver-allocated",
			}, "resource nvidia.com/gpu is served by DRA driver other.example.com, which the device kind does not "+
				"list", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod whose generated claim is missing fails closed
		Entry("an annotated pod whose generated claim is missing fails closed",
			partialPod{
				annotation: `{"devices":{"gpu.nvidia.com":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				limitByDRA: "missing-extended-claim",
			}, "not found", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/annotated pod with a non-GPU claim is kept when it uses the entity
		Entry("an annotated pod with a claim of another device is drained when it uses the GPU",
			partialPod{
				annotation: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`,
				limit:      "nvidia.com/gpu",
				claim:      corev1.PodResourceClaim{Name: "nic", ResourceClaimName: new("nic-claim")},
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod with GPU limit fails partial drain and is GPU-only drained
		Entry("an unannotated pod with a GPU limit fails the drain",
			partialPod{limit: "nvidia.com/gpu"}, missingAnnotation, 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/unannotated pod whose claim status says no claim was needed is not a GPU pod
		Entry("an unannotated pod whose claim status says that no claim was needed is not a GPU pod",
			partialPod{
				claim:      corev1.PodResourceClaim{Name: "gpu", ResourceClaimTemplateName: new("gpu-template")},
				boundClaim: noClaimNeeded,
			}, "", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAClaims_DetectsGPURequests/CPU-only pod is neither drained nor blocks the drain
		Entry("a pod with no device is not drained and does not block the drain", partialPod{}, "", 0),
	)

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices
	// The drain of the whole node with the GPU-only scope (podScope DevicePods) is not supported yet: only the partial
	// drain of ACC-1 is ported.
	DescribeTable("of a device of a configured kind are the pods whose devices of the kind the annotation records",
		func(ctx SpecContext, p partialPod, wantErr string, wantPods int) {
			namespace := createNamespace(ctx)

			createClaim(ctx, namespace, "accel-claim", exactly("device", "accel.example.com"), nil)
			createClaim(ctx, namespace, "accel-large-claim", exactly("device", "accel-large.example.com"), nil)

			kinds := devices.Kinds{
				"GPU": gpuKind(),
				"ACCEL": {Devices: []devices.Device{
					{ResourceNames: []string{"example.com/accel"}},
					{
						Driver:               "accel.example.com",
						DeviceClasses:        []string{"accel.example.com", "accel-large.example.com"},
						EntityValueAttribute: "serial",
					},
				}},
			}

			nodeName := createPartialPod(ctx, namespace, p)
			informers := NewInformers(env.Client, env.Clientset, kinds)

			expectPartialDrain(ctx, informers, namespace, nodeName,
				v1alpha1.EntitySelector{Kind: "ACCEL", Match: "ACC-1"}, wantErr, wantPods)
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using the entity through DRA is drained
		Entry("a pod that uses the device through DRA is drained",
			partialPod{
				annotation: `{"devices":{"accel.example.com":["ACC-1"]}}`,
				claim:      corev1.PodResourceClaim{Name: "device", ResourceClaimName: new("accel-claim")},
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using the entity through a device plugin is drained
		Entry("a pod that uses the device through a device plugin is drained",
			partialPod{annotation: `{"devices":{"example.com/accel":["ACC-1"]}}`, limit: "example.com/accel"}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod using another device of the entity type keeps running
		Entry("a pod that uses another device of the kind keeps running",
			partialPod{
				annotation: `{"devices":{"accel.example.com":["ACC-2"]}}`,
				claim:      corev1.PodResourceClaim{Name: "device", ResourceClaimName: new("accel-large-claim")},
			}, "", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/the same value under a name of another entity type keeps running
		Entry("a pod with the same ID under a name of another kind keeps running",
			partialPod{annotation: `{"devices":{"nvidia.com/gpu":["ACC-1"]}}`, limit: "nvidia.com/gpu"}, "", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/pod whose DeviceClass has no annotation entry fails the drain
		Entry("a pod whose DeviceClass has no annotation entry fails the drain",
			partialPod{
				annotation: `{"devices":{"example.com/accel":["ACC-2"]}}`,
				claim:      corev1.PodResourceClaim{Name: "device", ResourceClaimName: new("accel-large-claim")},
			}, "is requesting DeviceClass accel-large.example.com of DRA driver accel.example.com", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/unannotated pod with a device-plugin limit fails the drain
		Entry("an unannotated pod with a limit of a device plugin fails the drain",
			partialPod{limit: "example.com/accel"}, missingAnnotation, 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_ConfiguredEntityType_UsesItsDevices/CPU-only pod is neither drained nor blocks the drain
		Entry("a pod with no device is not drained and does not block the drain", partialPod{}, "", 0),
	)

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims
	DescribeTable("of a kind with only a DRA entry check the claims that the scheduler generates for a limit",
		func(ctx SpecContext, p partialPod, wantErr string, wantPods int) {
			namespace := createNamespace(ctx)

			for name, driver := range map[string]string{
				"accel-generated": "accel.example.com",
				"nic-generated":   "nic.example.com",
			} {
				createClaim(ctx, namespace, name, exactly("container-0-request-0", driver),
					&resourcev1.DeviceRequestAllocationResult{
						Request: "container-0-request-0", Driver: driver, Pool: "node-0", Device: "device-0",
					})
			}

			kinds := devices.Kinds{"ACCEL": {Devices: []devices.Device{{
				Driver: "accel.example.com", DeviceClasses: []string{"accel.example.com"}, EntityValueAttribute: "serial",
			}}}}

			nodeName := createPartialPod(ctx, namespace, p)
			informers := NewInformers(env.Client, env.Clientset, kinds)

			expectPartialDrain(ctx, informers, namespace, nodeName,
				v1alpha1.EntitySelector{Kind: "ACCEL", Match: "ACC-1"}, wantErr, wantPods)
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod without an entry for the driver fails partial drain
		Entry("a pod with no entry for the driver fails the drain",
			partialPod{
				annotation: `{"devices":{"example.com/other":["X-1"]}}`,
				limit:      "example.com/accel",
				limitByDRA: "accel-generated",
			}, "is requesting resource example.com/accel through DRA driver accel.example.com but its device "+
				"annotation has no entry for it", 0),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod with an entry for the driver is drained
		Entry("a pod with an entry for the driver is drained",
			partialPod{
				annotation: `{"devices":{"accel.example.com":["ACC-1"]}}`,
				limit:      "example.com/accel",
				limitByDRA: "accel-generated",
			}, "", 1),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestFindEvictablePodsInNamespaceAndNode_DRAOnlyEntityType_ChecksGeneratedClaims/pod whose generated claim uses a driver outside the entity type does not block the drain
		Entry("a pod whose generated claim uses a driver outside the kind does not block the drain",
			partialPod{
				annotation: `{"devices":{"example.com/other":["X-1"]}}`,
				limit:      "example.com/nic",
				limitByDRA: "nic-generated",
			}, "", 0),
	)
})
