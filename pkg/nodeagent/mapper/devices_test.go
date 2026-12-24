package mapper

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/utils/ptr"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

var _ = Describe("The annotation of the pod device mapper", func() {
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithAnnotationAdded
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithMultiplePodsResourcesAndDevices
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithNoAnnotation
	It("lists the device-plugin devices of each pod under the resource name, sorted and once each, and no other device",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)

			for _, name := range []string{"pod-1", "pod-2", "pod-3", "pod-4"} {
				createPod(ctx, namespace, kubelet.nodeName, name, nil)
			}

			kubelet.allocate(namespace, "pod-1", map[string][]deviceInfo{
				"container-1": slices.Concat(
					plugin("nvidia.com/gpu", "GPU-3", "GPU-2"),
					plugin("nvidia.com/pgpu", "GPU-1", "GPU-1"),
					plugin("unsupported-device", "device-4"),
					plugin("nvidia.com/gpu", "GPU-1"),
				),
				"container-2": slices.Concat(plugin("nvidia.com/pgpu", "GPU-2"), plugin("nvidia.com/gpu", "GPU-1")),
			})
			kubelet.allocate(namespace, "pod-2", map[string][]deviceInfo{
				"container-3": slices.Concat(plugin("nvidia.com/gpu", "GPU-1"), plugin("nvidia.com/pgpu", "GPU-7")),
			})
			kubelet.allocate(namespace, "pod-3", map[string][]deviceInfo{})
			kubelet.allocate(namespace, "pod-4", map[string][]deviceInfo{
				"container-4": plugin("unsupported-device", "device-7"),
			})

			startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "pod-1").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1","GPU-2","GPU-3"],"nvidia.com/pgpu":["GPU-1","GPU-2"]}`))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "pod-2").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"],"nvidia.com/pgpu":["GPU-7"]}`))
			Consistently(annotationsOf).
				WithArguments(ctx, namespace, "pod-3").
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName))
			Expect(annotationsOf(ctx, namespace, "pod-4")).NotTo(HaveKey(devices.PodDeviceAnnotationName))
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_SharedGPUReplicas_RecordTheGPUOnce
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_RenamedSharedGPU_RecordsTheGPUUUID
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_NoReplicaSeparator_KeepsTheIDs
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_ConfiguredEntityType_RecordsOnlyItsDevices
	It("lists a GPU that a device plugin shares once, with no replica suffix, and keeps the IDs of a resource with "+
		"no separator",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)

			for _, name := range []string{"shared-a", "shared-b", "renamed", "accel"} {
				createPod(ctx, namespace, kubelet.nodeName, name, nil)
			}

			kubelet.allocate(namespace, "shared-a", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-aaaa::0", "GPU-aaaa::3"),
				"container-2": plugin("nvidia.com/gpu", "GPU-bbbb::1"),
			})
			kubelet.allocate(namespace, "shared-b", map[string][]deviceInfo{
				"container-3": plugin("nvidia.com/gpu", "GPU-aaaa::1"),
			})
			kubelet.allocate(namespace, "renamed", map[string][]deviceInfo{
				"container-4": plugin("nvidia.com/gpu.shared", "GPU-aaaa::0"),
			})
			kubelet.allocate(namespace, "accel", map[string][]deviceInfo{
				"container-5": plugin("example.com/accel", "SN::1"),
			})

			kinds := gpuKinds()
			kinds["accel"] = incidentv1alpha1.DeviceKind{
				Devices: []incidentv1alpha1.DeviceSource{{ResourceNames: []string{"example.com/accel"}}},
			}
			startMapper(kinds, kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "shared-a").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-aaaa","GPU-bbbb"]}`))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "shared-b").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-aaaa"]}`))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "renamed").
				Should(haveDevices(`{"nvidia.com/gpu.shared":["GPU-aaaa"]}`))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "accel").
				Should(haveDevices(`{"example.com/accel":["SN::1"]}`))
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_DRADevices_RecordsTheAttributeValueUnderTheDriver
	// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestResourceSliceResolver_ResolvesDevicesOfItsNodeAndDriver
	// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestCurrentPoolSlices_KeepsOnlyTheNewestGenerationOfEachPool
	It("lists each DRA device under the driver, with its value in the newest ResourceSlices of the node and the driver",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			otherNode := uniqueName("node")

			createResourceSlice(ctx, kubelet.nodeName, gpuDriver, 2, uuids(map[string]string{
				"gpu-0": "GPU-a0",
				"gpu-1": "GPU-a1",
			}))
			createResourceSlice(ctx, kubelet.nodeName, gpuDriver, 1, uuids(map[string]string{"gpu-2": "GPU-stale"}))
			createResourceSlice(ctx, otherNode, gpuDriver, 2, uuids(map[string]string{"gpu-3": "GPU-b3"}))
			createResourceSlice(ctx, kubelet.nodeName, "other.example.com", 2, uuids(map[string]string{"gpu-4": "OTHER-4"}))

			for _, name := range []string{"dra-pod", "stale-pod", "other-node-pod", "other-driver-pod"} {
				createPod(ctx, namespace, kubelet.nodeName, name, nil)
			}

			kubelet.allocate(namespace, "dra-pod", map[string][]deviceInfo{
				"container-1": slices.Concat(
					dra(gpuDriver, kubelet.nodeName, "gpu-1", "gpu-0", "gpu-1"),
					dra("other.example.com", kubelet.nodeName, "gpu-0"),
					plugin("nvidia.com/gpu", "GPU-plugin"),
				),
			})
			kubelet.allocate(namespace, "stale-pod", map[string][]deviceInfo{
				"container-2": dra(gpuDriver, kubelet.nodeName, "gpu-2"),
			})
			kubelet.allocate(namespace, "other-node-pod", map[string][]deviceInfo{
				"container-3": dra(gpuDriver, otherNode, "gpu-3"),
			})
			kubelet.allocate(namespace, "other-driver-pod", map[string][]deviceInfo{
				"container-4": dra(gpuDriver, kubelet.nodeName, "gpu-4"),
			})

			startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "dra-pod").
				Should(haveDevices(`{"gpu.nvidia.com":["GPU-a0","GPU-a1"],"nvidia.com/gpu":["GPU-plugin"]}`))

			for _, name := range []string{"stale-pod", "other-node-pod", "other-driver-pod"} {
				Expect(annotationsOf(ctx, namespace, name)).NotTo(HaveKey(devices.PodDeviceAnnotationName), name)
			}
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestAttributeValue_QualifiedAndUnqualifiedNames
	DescribeTable("lists the value of the attribute of the kind, with or without the domain of the driver, when it "+
		"is a string that is not empty",
		func(
			ctx SpecContext,
			attribute string,
			attributes map[resourcev1.QualifiedName]resourcev1.DeviceAttribute,
			want string,
		) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createResourceSlice(
				ctx,
				kubelet.nodeName,
				gpuDriver,
				1,
				map[string]map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"gpu-0": attributes},
			)
			createPod(ctx, namespace, kubelet.nodeName, "dra-pod", nil)
			kubelet.allocate(namespace, "dra-pod", map[string][]deviceInfo{
				"container-1": dra(gpuDriver, kubelet.nodeName, "gpu-0"),
			})

			kinds := incidentv1alpha1.DeviceKinds{
				"gpu": {
					Devices: []incidentv1alpha1.DeviceSource{{
						Driver:               gpuDriver,
						DeviceClasses:        []string{gpuDriver},
						EntityValueAttribute: attribute,
					}},
				},
			}
			source := startMapper(kinds, kubelet, chartUser, testPeriod)

			if want == "" {
				Eventually(ready(source)).Should(Succeed())
				Consistently(annotationsOf).
					WithArguments(ctx, namespace, "dra-pod").
					ShouldNot(HaveKey(devices.PodDeviceAnnotationName))

				return
			}

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "dra-pod").
				Should(haveDevices(`{"gpu.nvidia.com":["` + want + `"]}`))
		},
		Entry(
			"an attribute with no domain",
			"uuid",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"uuid": {StringValue: ptr.To("GPU-1")}},
			"GPU-1",
		),
		Entry(
			"the attribute with the domain of the driver, for an attribute with no domain",
			gpuDriver+"/uuid",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"uuid": {StringValue: ptr.To("GPU-1")}},
			"GPU-1",
		),
		Entry(
			"the attribute with no domain, for an attribute with the domain of the driver",
			"productName",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
				gpuDriver + "/productName": {StringValue: ptr.To("H100")},
			},
			"H100",
		),
		Entry(
			"a standard attribute",
			"resource.kubernetes.io/pciBusID",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
				"resource.kubernetes.io/pciBusID": {StringValue: ptr.To("0000:3b:00.0")},
			},
			"0000:3b:00.0",
		),
		Entry(
			"no value for the attribute with no domain, for an attribute of another domain",
			"serial",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
				"other.example.com/serial": {StringValue: ptr.To("SN-other")},
			},
			"",
		),
		Entry(
			"no value for an attribute that is not a string",
			"index",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"index": {IntValue: ptr.To[int64](3)}},
			"",
		),
		Entry(
			"no value for an empty string",
			"empty",
			map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{"empty": {StringValue: ptr.To("")}},
			"",
		),
	)

	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_UnresolvedDRADevice_LeavesThePodOut
	// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestResourceSliceResolver_ResolvedDevice_IsNotListedAgain
	It("gives no annotation to a pod with a DRA device that has no value yet, and writes it when the driver "+
		"publishes the device",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createResourceSlice(ctx, kubelet.nodeName, gpuDriver, 1, uuids(map[string]string{"gpu-0": "GPU-a0"}))

			for _, name := range []string{"mixed-pod", "plugin-pod"} {
				createPod(ctx, namespace, kubelet.nodeName, name, nil)
			}

			kubelet.allocate(namespace, "mixed-pod", map[string][]deviceInfo{
				"container-1": slices.Concat(
					plugin("nvidia.com/gpu", "GPU-plugin"),
					dra(gpuDriver, kubelet.nodeName, "gpu-0", "gpu-9"),
				),
			})
			kubelet.allocate(namespace, "plugin-pod", map[string][]deviceInfo{
				"container-2": plugin("nvidia.com/gpu", "GPU-other"),
			})

			startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "plugin-pod").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-other"]}`))
			Consistently(annotationsOf).
				WithArguments(ctx, namespace, "mixed-pod").
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName))

			createResourceSlice(ctx, kubelet.nodeName, gpuDriver, 2, uuids(map[string]string{"gpu-9": "GPU-a9"}))

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "mixed-pod").
				Should(
					haveDevices(`{"gpu.nvidia.com":["GPU-a0","GPU-a9"],"nvidia.com/gpu":["GPU-plugin"]}`),
					"gpu-0 keeps the value of the first read",
				)
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithAnnotationUpdated
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithAnnotationRemoved
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithEmptyAnnotationRemoved
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_Annotations_KeepsOnlyTheDeviceAnnotation
	It("replaces an annotation that differs from the devices of the pod, and removes the annotation of a pod with "+
		"no device of a kind",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			old := map[string]string{
				devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-456"]}}`,
				"example.com/owner":             "team-a",
			}

			createPod(ctx, namespace, kubelet.nodeName, "changed", old)
			createPod(ctx, namespace, kubelet.nodeName, "no-device", old)
			createPod(ctx, namespace, kubelet.nodeName, "empty", map[string]string{devices.PodDeviceAnnotationName: ""})
			kubelet.allocate(namespace, "changed", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-123"),
			})

			startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "changed").
				Should(And(haveDevices(`{"nvidia.com/gpu":["GPU-123"]}`), HaveKeyWithValue("example.com/owner", "team-a")))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "no-device").
				Should(And(Not(HaveKey(devices.PodDeviceAnnotationName)), HaveKeyWithValue("example.com/owner", "team-a")))
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "empty").
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName))
		})

	It("removes the annotation of a pod that has ended, which the PodResources API does not find", func(ctx SpecContext) {
		kubelet := startKubelet()
		namespace := createNamespace(ctx)
		written := map[string]string{devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`}

		for name, phase := range map[string]corev1.PodPhase{"succeeded": corev1.PodSucceeded, "failed": corev1.PodFailed} {
			pod := createPod(ctx, namespace, kubelet.nodeName, name, written)
			pod.Status.Phase = phase
			Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
		}

		startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

		for _, name := range []string{"succeeded", "failed"} {
			Eventually(annotationsOf).
				WithArguments(ctx, namespace, name).
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName), name)
		}
	})

	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithAnnotationNotChanged
	It("does not write an annotation that is current, also after its own write", func(ctx SpecContext) {
		kubelet := startKubelet()
		namespace := createNamespace(ctx)
		current := createPod(
			ctx,
			namespace,
			kubelet.nodeName,
			"current",
			map[string]string{devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["GPU-1"]}}`},
		)
		createPod(ctx, namespace, kubelet.nodeName, "new", nil)
		kubelet.allocate(namespace, "current", map[string][]deviceInfo{
			"container-1": plugin("nvidia.com/gpu", "GPU-1"),
		})
		kubelet.allocate(namespace, "new", map[string][]deviceInfo{
			"container-2": plugin("nvidia.com/gpu", "GPU-2"),
		})

		startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

		Eventually(annotationsOf).
			WithArguments(ctx, namespace, "new").
			Should(haveDevices(`{"nvidia.com/gpu":["GPU-2"]}`))

		written, err := resourceVersionOf(ctx, namespace, "new")
		Expect(err).NotTo(HaveOccurred())

		Consistently(resourceVersionOf).
			WithArguments(ctx, namespace, "new").
			Should(Equal(written))
		Expect(resourceVersionOf(ctx, namespace, "current")).To(Equal(current.ResourceVersion))
	})
})
