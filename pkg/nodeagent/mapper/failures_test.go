package mapper

import (
	"context"
	"net/http"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// holdFinalizer keeps a deleted pod, as the kubelet keeps a pod until its containers stop.
const holdFinalizer = "example.com/hold"

// podList returns the body of a pod list whose items start with the pod, and continue with after.
func podList(after string) func(pod string) string {
	return func(pod string) string {
		return `{"kind":"PodList","items":[` + pod + after
	}
}

// body returns the body as it is, for a body that names no pod.
func body(text string) func(string) string {
	return func(string) string {
		return text
	}
}

// servePodList creates the pod a with a GPU on the node of kubelet, and makes /pods answer the list of pod a.
func servePodList(ctx context.Context, kubelet *testKubelet, list func(pod string) string) string {
	GinkgoHelper()

	namespace := createNamespace(ctx)
	createPod(ctx, namespace, kubelet.nodeName, "a", nil)
	kubelet.allocate(namespace, "a", map[string][]deviceInfo{
		"container-1": plugin("nvidia.com/gpu", "GPU-1"),
	})

	listed := []byte(list(`{"metadata":{"name":"a","namespace":"` + namespace + `"}}`))

	kubelet.setPodsHook(func(writer http.ResponseWriter, _ *http.Request) bool {
		_, err := writer.Write(listed)

		return err == nil
	})

	return namespace
}

var _ = Describe("The reads and the writes of the pod device mapper", func() {
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithListPodsError
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPodsWithInvalidResponseCode
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPodsWithRetry
	It("are not ready while a list of the pods of the kubelet fails, and list them again after a backoff, before the "+
		"period ends",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, kubelet.nodeName, "workload", nil)
			kubelet.allocate(namespace, "workload", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-1"),
			})

			down := &atomic.Bool{}
			down.Store(true)
			kubelet.setPodsHook(func(writer http.ResponseWriter, _ *http.Request) bool {
				if down.Load() {
					http.Error(writer, "the kubelet failed", http.StatusInternalServerError)
				}

				return down.Load()
			})

			source := startMapper(gpuKinds(), kubelet, chartUser, time.Hour)

			Consistently(ready(source)).ShouldNot(Succeed())
			Expect(annotationsOf(ctx, namespace, "workload")).NotTo(HaveKey(devices.PodDeviceAnnotationName))

			down.Store(false)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "workload").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))
			Eventually(ready(source)).Should(Succeed())
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithListPodResourcesError
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResourcesError
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResourcesErrorWithRetry
	It("try a pass that the PodResources API fails again after a backoff, before the period ends", func(ctx SpecContext) {
		kubelet := startKubelet()
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, kubelet.nodeName, "workload", nil)
		kubelet.allocate(namespace, "workload", map[string][]deviceInfo{
			"container-1": plugin("nvidia.com/gpu", "GPU-1"),
		})

		down := &atomic.Bool{}
		down.Store(true)
		kubelet.setGetErr(func() error {
			if down.Load() {
				return status.Error(codes.Unavailable, "the kubelet restarts")
			}

			return nil
		})

		source := startMapper(gpuKinds(), kubelet, chartUser, time.Hour)

		Eventually(ready(source)).Should(Succeed())
		Consistently(annotationsOf).
			WithArguments(ctx, namespace, "workload").
			ShouldNot(HaveKey(devices.PodDeviceAnnotationName))

		down.Store(false)

		Eventually(annotationsOf).
			WithArguments(ctx, namespace, "workload").
			Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))
	})

	It("skip a pod in its delete that the PodResources API no longer finds, with no failed pass and no retry",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, kubelet.nodeName, "evicted", nil)
			pod.Finalizers = append(pod.Finalizers, holdFinalizer)
			Expect(env.Client.Update(ctx, pod)).To(Succeed())
			Expect(env.Client.Delete(ctx, pod)).To(Succeed())

			DeferCleanup(func(ctx SpecContext) {
				noFinalizers := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))
				Expect(client.IgnoreNotFound(env.Client.Patch(ctx, pod, noFinalizers))).To(Succeed())
			})

			reads := &atomic.Int32{}
			kubelet.setGetErr(func() error {
				reads.Add(1)

				return status.Error(codes.NotFound, "pod evicted in namespace "+namespace+" not found")
			})

			source := startMapper(gpuKinds(), kubelet, chartUser, time.Hour)

			Eventually(ready(source)).Should(Succeed())
			Eventually(reads.Load).Should(BeEquivalentTo(1))
			Consistently(reads.Load).
				WithTimeout(2*time.Second).
				Should(BeEquivalentTo(1), "a failed pass reads the PodResources API again after a backoff")
		})

	It("skip a pod that the PodResources API no longer finds when a new list of the kubelet lacks it, with no read "+
		"of the API server, also while the API server has the pod",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, kubelet.nodeName, "moved", nil)

			lists := &atomic.Int32{}
			kubelet.setPodsHook(func(writer http.ResponseWriter, _ *http.Request) bool {
				firstList := lists.Add(1) == 1
				if firstList {
					return false
				}

				_, err := writer.Write([]byte(`{"kind":"PodList","items":[]}`))
				Expect(err).NotTo(HaveOccurred())

				return true
			})

			reads := &atomic.Int32{}
			kubelet.setGetErr(func() error {
				reads.Add(1)

				return status.Error(codes.NotFound, "pod moved in namespace "+namespace+" not found")
			})

			source := startMapper(gpuKinds(), kubelet, chartUser, time.Hour)

			Eventually(ready(source)).Should(Succeed())
			Eventually(reads.Load).Should(BeEquivalentTo(1))
			Consistently(reads.Load).
				WithTimeout(2*time.Second).
				Should(BeEquivalentTo(1), "a failed pass reads the PodResources API again after a backoff")
			Expect(lists.Load()).To(BeEquivalentTo(2), "the pass lists the kubelet again for the pod")
		})

	It("start the lists of the kubelet one period apart, also when a list takes a part of the period",
		func() {
			const (
				period   = 1500 * time.Millisecond
				listTime = 600 * time.Millisecond
			)

			kubelet := startKubelet()

			var (
				mu         sync.Mutex
				listStarts []time.Time
			)

			kubelet.setPodsHook(func(writer http.ResponseWriter, _ *http.Request) bool {
				mu.Lock()
				listStarts = append(listStarts, time.Now())
				mu.Unlock()

				time.Sleep(listTime)

				_, err := writer.Write([]byte(`{"kind":"PodList","items":[]}`))

				return err == nil
			})

			startMapper(gpuKinds(), kubelet, chartUser, period)

			startsSoFar := func() []time.Time {
				mu.Lock()
				defer mu.Unlock()

				return slices.Clone(listStarts)
			}

			Eventually(startsSoFar).
				WithTimeout(10 * time.Second).
				Should(WithTransform(func(starts []time.Time) int { return len(starts) }, BeNumerically(">=", 3)))

			starts := startsSoFar()
			previous := starts[0]

			for _, start := range starts[1:3] {
				Expect(start.Sub(previous)).To(
					BeNumerically("<", period+listTime/2),
					"a list starts one period after the start of the last list, not after its end",
				)

				previous = start
			}
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_HungKubelet_ReturnsWhenTheCallDeadlinePasses
	It("are not ready when the kubelet does not answer in two thirds of the period, and read it again",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, kubelet.nodeName, "workload", nil)
			kubelet.allocate(namespace, "workload", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-1"),
			})

			hung := &atomic.Bool{}
			hung.Store(true)
			kubelet.setPodsHook(func(_ http.ResponseWriter, request *http.Request) bool {
				if hung.Load() {
					<-request.Context().Done()
				}

				return hung.Load()
			})

			source := startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Consistently(ready(source)).ShouldNot(Succeed())

			hung.Store(false)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "workload").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))
			Eventually(ready(source)).Should(Succeed())
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_TokenRotatedMidRetry_SecondAttemptSendsTheNewToken
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestProjectedTokenFile_RereadsFileAndDoesNotRetainRemovedToken
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestNewKubeletHTTPSClient_DefaultTransport_UsesProjectedTokens
	It("send the token of the token file with each read, so they read the kubelet at once after a rotation of the token",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, kubelet.nodeName, "before", nil)
			kubelet.allocate(namespace, "before", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-1"),
			})

			startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "before").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))

			kubelet.rotateToken("token-2")
			createPod(ctx, namespace, kubelet.nodeName, "after", nil)
			kubelet.allocate(namespace, "after", map[string][]deviceInfo{
				"container-2": plugin("nvidia.com/gpu", "GPU-2"),
			})

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "after").
				WithTimeout(10*time.Second).
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-2"]}`), "client-go keeps a token file for a minute")
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_ResponseShape
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods
	DescribeTable("use a pod list in each complete form",
		func(ctx SpecContext, list func(pod string) string, listsPod bool) {
			kubelet := startKubelet()
			namespace := servePodList(ctx, kubelet, list)

			source := startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Eventually(ready(source)).Should(Succeed())

			if listsPod {
				Eventually(annotationsOf).
					WithArguments(ctx, namespace, "a").
					Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))
			}
		},
		Entry("a list with white space after it", podList("]} \n\t"), true),
		Entry("a list with null items", body(`{"items":null}`), false),
		Entry("a list with no items", body(`{"kind":"PodList","metadata":{}}`), false),
	)

	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_ResponseShape
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPods_TruncatedResponse_ReturnsErrorAndNoPods
	// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient_test.go: TestListPodsWithUnmarshalError
	DescribeTable("use no pod of a pod list that is not complete JSON, and are not ready",
		func(ctx SpecContext, list func(pod string) string) {
			kubelet := startKubelet()
			namespace := servePodList(ctx, kubelet, list)

			source := startMapper(gpuKinds(), kubelet, chartUser, testPeriod)

			Consistently(ready(source)).ShouldNot(Succeed())
			Expect(annotationsOf(ctx, namespace, "a")).NotTo(HaveKey(devices.PodDeviceAnnotationName))
		},
		Entry("a list with text after it", podList("]} extra text")),
		Entry("a list with a second list after it", podList(`]}{"items":[]}`)),
		Entry("an array in place of a list", body(`[]`)),
		Entry("items that are not an array", body(`{"items":{}}`)),
		Entry("an item that is not an object", body(`{"items":[1]}`)),
		Entry("an empty body", body("")),
		Entry("a body that ends before the items", body(`{"kind":"PodList",`)),
		Entry("a body that ends in a pod", podList(`,{"metadata":{"na`)),
		Entry("a body that ends between two pods", podList(",")),
		Entry("a body that ends after the items", podList("]")),
		Entry("a body that ends in the last field", podList(`],"metadata":{`)),
	)

	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotations_DRALookupFails_UpdatesOtherPodsAndReturnsError
	// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: TestListPodResources_DRALookupFails_ReturnsOtherPodsAndTheError
	// NVSentinel: pod-device-mapper/pkg/mapper/devices_test.go: TestResourceSliceResolver_ListDenied_ReturnsErrorAndKeepsOtherValues
	It("keep the annotations of the other pods current when they cannot read the ResourceSlices, and write the "+
		"annotation of the DRA pod after the user gets the right",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createResourceSlice(ctx, kubelet.nodeName, gpuDriver, 1, uuids(map[string]string{"gpu-0": "GPU-a0"}))

			for _, name := range []string{"dra-pod", "plugin-pod"} {
				createPod(ctx, namespace, kubelet.nodeName, name, nil)
			}

			kubelet.allocate(namespace, "dra-pod", map[string][]deviceInfo{
				"container-1": dra(gpuDriver, kubelet.nodeName, "gpu-0"),
			})
			kubelet.allocate(namespace, "plugin-pod", map[string][]deviceInfo{
				"container-2": plugin("nvidia.com/gpu", "GPU-plugin"),
			})

			user, config := newUser(ctx, patchPods)
			startMapper(gpuKinds(), kubelet, config, testPeriod)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "plugin-pod").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-plugin"]}`))
			Consistently(annotationsOf).
				WithArguments(ctx, namespace, "dra-pod").
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName))

			grant(ctx, user, listResourceSlices)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "dra-pod").
				Should(haveDevices(`{"gpu.nvidia.com":["GPU-a0"]}`))
		})

	// NVSentinel: pod-device-mapper/pkg/mapper/host_auth_integration_test.go: TestHostMapper_SeparateCredentials_RequiresPodPatchPermission
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithRetryablePatchError
	// NVSentinel: pod-device-mapper/pkg/mapper/mapper_test.go: TestUpdatePodDevicesAnnotationsWithNonRetryablePatchError
	It("try a write that the API server refuses again, and write the annotation when the user gets the right",
		func(ctx SpecContext) {
			kubelet := startKubelet()
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, kubelet.nodeName, "workload", nil)
			kubelet.allocate(namespace, "workload", map[string][]deviceInfo{
				"container-1": plugin("nvidia.com/gpu", "GPU-1"),
			})

			user, config := newUser(ctx, listResourceSlices)
			source := startMapper(gpuKinds(), kubelet, config, testPeriod)

			Eventually(ready(source)).Should(Succeed())
			Consistently(annotationsOf).
				WithArguments(ctx, namespace, "workload").
				ShouldNot(HaveKey(devices.PodDeviceAnnotationName))

			grant(ctx, user, patchPods)

			Eventually(annotationsOf).
				WithArguments(ctx, namespace, "workload").
				Should(haveDevices(`{"nvidia.com/gpu":["GPU-1"]}`))
		})

	It("do not start without the PodResources socket of the kubelet", func() {
		_, err := NewPodDeviceMapper(gpuKinds(), env.Clientset, "node", filepath.Join(GinkgoT().TempDir(), "kubelet.sock"))

		Expect(err).To(MatchError(ContainSubstring("failed to find the PodResources socket")))
	})
})
