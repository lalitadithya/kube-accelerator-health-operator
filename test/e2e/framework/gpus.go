package framework

import (
	"context"
	"encoding/json"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The GPUs of the real nodes: the simulated GPUs of the example DRA driver. The chart maps the device kind GPU to the
// driver. Thus an incident of a GPU names the kind GPU and the UUID of the GPU.
const (
	// GPU is the device kind of a GPU in an incident.
	GPU = "GPU"

	// GPUDeviceClass is the DeviceClass of the GPUs of the example DRA driver.
	GPUDeviceClass = "gpu.example.com"

	// GPUDriver is the DRA driver of the GPUs, which is the key of the GPUs in the annotation of the pod device mapper.
	GPUDriver = "gpu.example.com"

	// ComponentReset is the action that resets a device.
	ComponentReset = "COMPONENT_RESET"

	// gpuClaim is the name of the ResourceClaimTemplate of [Framework.CreateGPUPods], and of its request.
	gpuClaim = "gpu"
)

// NewGPUIncident returns a builder of a critical failure of the GPU of the node, with a recovery ladder of one step:
// [ComponentReset] on the GPU. The incident service records it as a DeviceFailed entry.
func NewGPUIncident(node, gpu string) *IncidentBuilder {
	return NewIncident(node).WithDevice(GPU, gpu).WithLadder(Step(incidentv1.ScopeType_DEVICE, ComponentReset))
}

// NodeSelector returns the selector of the node in an Incident.
func NodeSelector(node string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
}

// DeviceSelector returns the selector of a device in an Incident, such as a GPU with its UUID.
func DeviceSelector(kind, id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: kind, Match: id}
}

// CreateGPUPods creates count pods on the real node, each with one GPU of the example DRA driver, and returns their
// names. Each pod gets its own ResourceClaim, from a ResourceClaimTemplate that CreateGPUPods creates in the namespace.
// The scheduler must allocate the claim of a pod. Thus a pod selects the node by its hostname label, and does not
// bind with spec.nodeName. The pods replace busybox-pod-with-devices.yaml of NVSentinel.
// NVSentinel: tests/helpers/kube.go: NewGPUPodSpec
func (f *Framework) CreateGPUPods(ctx context.Context, namespace, node string, count int, opts PodOptions) []string {
	ginkgo.GinkgoHelper()

	template := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: gpuClaim, Namespace: namespace},
		Spec: resourcev1.ResourceClaimTemplateSpec{Spec: resourcev1.ResourceClaimSpec{
			Devices: resourcev1.DeviceClaim{Requests: []resourcev1.DeviceRequest{{
				Name:    gpuClaim,
				Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: GPUDeviceClass},
			}}},
		}},
	}

	if err := f.Client.Create(ctx, template); !apierrors.IsAlreadyExists(err) {
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}

	mutate := opts.Mutate
	opts.Mutate = func(pod *corev1.Pod) {
		pod.Spec.NodeName = ""
		pod.Spec.NodeSelector = map[string]string{corev1.LabelHostname: node}
		pod.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: gpuClaim, ResourceClaimTemplateName: ptr.To(gpuClaim)}}
		pod.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: gpuClaim}}

		if mutate != nil {
			mutate(pod)
		}
	}

	return f.CreatePods(ctx, namespace, node, count, opts)
}

// PodGPU waits until the pod device mapper writes the GPU of the pod in the device annotation. It returns the UUID of
// the GPU. The pod has one GPU of [Framework.CreateGPUPods].
func (f *Framework) PodGPU(ctx context.Context, namespace, name string) string {
	ginkgo.GinkgoHelper()

	var gpu string

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		pod, err := f.GetPod(ctx, namespace, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())

		value, ok := pod.Annotations[devices.PodDeviceAnnotationName]
		g.Expect(ok).To(gomega.BeTrue(), "the pod device mapper did not annotate the pod %s/%s", namespace, name)

		annotation := devices.DeviceAnnotation{}
		g.Expect(json.Unmarshal([]byte(value), &annotation)).To(gomega.Succeed())
		g.Expect(annotation.Devices[GPUDriver]).To(gomega.HaveLen(1), "the GPUs of the pod %s/%s", namespace, name)

		gpu = annotation.Devices[GPUDriver][0]
	}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.Succeed())

	return gpu
}
