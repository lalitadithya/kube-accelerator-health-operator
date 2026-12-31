package controller

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// draDevice identifies a device that the kubelet reports for a DRA allocation.
// NVSentinel: pod-device-mapper/pkg/mapper/devices.go: draDevice
type draDevice struct {
	// driver is the name of the DRA driver.
	driver string
	// pool is the name of the pool of the device.
	pool string
	// name is the name of the device in the pool.
	name string
}

// podResourcesQPS is the rate of the calls to the PodResources API: a fifth of the 100 a second of all the clients.
const podResourcesQPS = 20

// transportTimeout is the longest TLS handshake, idle connection and wait for the response headers of the kubelet.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: NewKubeletHTTPSClient
const transportTimeout = 30 * time.Second

// errorBodyLimit is the most bytes of the body of a failed response that an error shows.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletHTTPSClient.fetchPods
const errorBodyLimit = 512

// KubeletPod is a pod of the /pods endpoint with only the fields of a reconcile: the request of the controller.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: KubeletPod
type KubeletPod struct {
	// Namespace is the namespace of the pod.
	Namespace string
	// Name is the name of the pod.
	Name string
	// UID is the UID of the pod.
	UID types.UID
	// Phase is the phase of the pod.
	Phase corev1.PodPhase
	// Annotation is the value of the device annotation of the pod.
	Annotation string
	// HasAnnotation is true when the pod has the device annotation, also with an empty value.
	HasAnnotation bool
	// Terminating is true when the pod has a deletion time.
	Terminating bool
}

// kubeletPodJSON is the part of the JSON of a pod that decodePodList reads.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: kubeletPodJSON
type kubeletPodJSON struct {
	// Metadata is the metadata of the pod.
	Metadata struct {
		// Name is the name of the pod.
		Name string `json:"name"`
		// Namespace is the namespace of the pod.
		Namespace string `json:"namespace"`
		// UID is the UID of the pod.
		UID types.UID `json:"uid"`
		// Annotations are the annotations of the pod.
		Annotations map[string]string `json:"annotations"`
		// DeletionTimestamp is the deletion time of the pod, or nil.
		DeletionTimestamp *metav1.Time `json:"deletionTimestamp"`
	} `json:"metadata"`
	// Status is the status of the pod.
	Status struct {
		// Phase is the phase of the pod.
		Phase corev1.PodPhase `json:"phase"`
	} `json:"status"`
}

// Name is the name of the controller in the logs and the metrics, and the field manager of its patches.
const Name = "pod-device-mapper"

// reconcileTimeout is the longest reconcile, so that a kubelet that does not answer cannot stop the worker.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: defaultListPodsTimeout
const reconcileTimeout = 20 * time.Second

// firstBackoff is the wait after the first failed kubelet list, as after the first failed reconcile of a controller.
const firstBackoff = 5 * time.Millisecond
