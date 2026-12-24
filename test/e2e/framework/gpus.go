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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// The GPUs of the real nodes: the simulated GPUs of the example DRA driver.
const (
	// GPU is the device kind of a GPU in an incident: the component kind, in lowercase letters.
	GPU = "gpu"

	// GPUDeviceClass is the DeviceClass of the GPUs of the example DRA driver.
	GPUDeviceClass = "gpu.example.com"

	// GPUDriver is the DRA driver of the GPUs, which is the key of the GPUs in the annotation of the node-agent.
	GPUDriver = "gpu.example.com"

	// ComponentReset is the action that resets a device.
	ComponentReset = "COMPONENT_RESET"

	// gpuClaim is the name of the ResourceClaimTemplate of [Framework.CreateGPUPods], and of its request.
	gpuClaim = "gpu"
)

// NewGPUIncident returns a builder of a critical failure of the GPU of the node, with one step: [ComponentReset].
func NewGPUIncident(nodeName, gpu string) *IncidentBuilder {
	return NewIncident(nodeName).
		WithDevice(GPU, gpu).
		WithLadder(Step(incidentv1.ScopeType_DEVICE, ComponentReset))
}

// NodeSelector returns the selector of the node in an Incident.
func NodeSelector(nodeName string) incidentv1alpha1.EntitySelector {
	return incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName}
}

// DeviceSelector returns the selector of a device in an Incident, such as a GPU with its UUID.
func DeviceSelector(kind, id string) incidentv1alpha1.EntitySelector {
	return incidentv1alpha1.EntitySelector{Kind: kind, Match: id}
}

// CreateGPUClaimTemplate creates the ResourceClaimTemplate of a GPU in the namespace, if absent, and returns its name.
func (f *Framework) CreateGPUClaimTemplate(ctx context.Context, namespace string) string {
	ginkgo.GinkgoHelper()

	template := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: gpuClaim, Namespace: namespace},
		Spec: resourcev1.ResourceClaimTemplateSpec{
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{{
						Name:    gpuClaim,
						Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: GPUDeviceClass},
					}},
				},
			},
		},
	}

	if err := f.Client.Create(ctx, template); !apierrors.IsAlreadyExists(err) {
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}

	return gpuClaim
}

// CreateGPUPods creates count pods with a claim of one GPU on the real node, changed by mutate, and returns the names.
// NVSentinel: tests/helpers/kube.go: NewGPUPodSpec
func (f *Framework) CreateGPUPods(
	ctx context.Context,
	namespace string,
	nodeName string,
	count int,
	mutate ...func(*corev1.Pod),
) []string {
	ginkgo.GinkgoHelper()

	f.CreateGPUClaimTemplate(ctx, namespace)

	return f.CreatePods(ctx, namespace, nodeName, count, PodOptions{
		Mutate: func(pod *corev1.Pod) {
			pod.Spec.NodeName = ""
			pod.Spec.NodeSelector = map[string]string{corev1.LabelHostname: nodeName}
			pod.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: gpuClaim, ResourceClaimTemplateName: ptr.To(gpuClaim)}}
			pod.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: gpuClaim}}

			for _, change := range mutate {
				change(pod)
			}
		},
	})
}

// PodGPU waits until the node-agent writes the GPU of the pod in its annotation, and returns its UUID.
func (f *Framework) PodGPU(ctx context.Context, namespace, name string) string {
	ginkgo.GinkgoHelper()

	var gpu string

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		pod, err := f.GetPod(ctx, namespace, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())

		value, ok := pod.Annotations[devices.PodDeviceAnnotationName]
		g.Expect(ok).To(gomega.BeTrue(), "the node-agent did not annotate the pod %s/%s", namespace, name)

		annotation := devices.DeviceAnnotation{}
		g.Expect(json.Unmarshal([]byte(value), &annotation)).To(gomega.Succeed())
		g.Expect(annotation.Devices[GPUDriver]).To(gomega.HaveLen(1), "the GPUs of the pod %s/%s", namespace, name)

		gpu = annotation.Devices[GPUDriver][0]
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.Succeed())

	return gpu
}
