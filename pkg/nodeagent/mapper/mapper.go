package mapper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its patches.
const Name = "pod-device-mapper"

// passTimeout is the longest pass, so that a kubelet that does not answer cannot stop the worker.
// NVSentinel: pod-device-mapper/pkg/mapper/httpsclient.go: defaultListPodsTimeout
const passTimeout = 20 * time.Second

// PodDeviceMapper is the reconciler of the device annotation of a pod of the node, which the Source queues.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper
type PodDeviceMapper struct {
	// kubeletGRPCClient gets the devices of a pod.
	kubeletGRPCClient *kubeletGRPClient
	// filter holds the devices that the mapper records.
	filter deviceFilter
	// resolver finds the value that identifies each DRA device.
	resolver *resourceSliceResolver
	// clientset patches the pods, and lists the ResourceSlices.
	clientset kubernetes.Interface
	// kubelet lists the pods of the node for a pod that the PodResources API does not find: the client of the Source.
	kubelet *kubeletHTTPSClient
}

// NewPodDeviceMapper returns the reconciler of the device kinds on the node, with the PodResources API at socket.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: NewPodDeviceMapper
func NewPodDeviceMapper(
	kinds incidentv1alpha1.DeviceKinds,
	clientset kubernetes.Interface,
	nodeName string,
	socket string,
) (*PodDeviceMapper, error) {
	grpcClient, err := newKubeletGRPClient(socket)
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the PodResources API: %w", err)
	}

	filter := newDeviceFilter(kinds)

	return &PodDeviceMapper{
		kubeletGRPCClient: grpcClient,
		filter:            filter,
		resolver:          newResourceSliceResolver(clientset, nodeName, filter.attributeByDriver),
		clientset:         clientset,
	}, nil
}

// SetupWithManager registers the controller with its only source, the readiness check of source, and the connection.
func (mapper *PodDeviceMapper) SetupWithManager(mgr ctrl.Manager, source *Source) error {
	mapper.kubelet = source.kubeletHTTPSClient

	if err := mgr.AddReadyzCheck("kubelet", source.checkReady); err != nil {
		return fmt.Errorf("failed to add the readiness check: %w", err)
	}

	if err := mgr.Add(manager.RunnableFunc(mapper.closeConnection)); err != nil {
		return fmt.Errorf("failed to add the close of the PodResources connection: %w", err)
	}

	err := builder.TypedControllerManagedBy[KubeletPod](mgr).
		Named(Name).
		WithOptions(controller.TypedOptions[KubeletPod]{
			MaxConcurrentReconciles: 1,
			ReconciliationTimeout:   passTimeout,
		}).
		WithLogConstructor(func(pod *KubeletPod) logr.Logger {
			logger := mgr.GetLogger().WithValues("controller", Name)
			if pod != nil {
				logger = logger.WithValues("pod", klog.KRef(pod.Namespace, pod.Name))
			}

			return logger
		}).
		WatchesRawSource(source).
		Complete(mapper)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// closeConnection closes the connection to the PodResources API when ctx ends.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: kubeletGRPClient.Close
func (mapper *PodDeviceMapper) closeConnection(ctx context.Context) error {
	<-ctx.Done()

	if err := mapper.kubeletGRPCClient.connection.Close(); err != nil {
		return fmt.Errorf("failed to close the PodResources connection: %w", err)
	}

	return nil
}

// Reconcile writes the devices of the pod in the PodResources API to its annotation; a pod that has ended has none.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper.UpdatePodDevicesAnnotations
func (mapper *PodDeviceMapper) Reconcile(ctx context.Context, pod KubeletPod) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	if hasEnded(pod.Phase) {
		logger.V(4).Info("Did not read the devices of the pod: it has ended, so it has none", "phase", pod.Phase)

		return reconcile.Result{}, mapper.updateAnnotation(ctx, pod, nil)
	}

	podResources, err := mapper.kubeletGRPCClient.GetPodResources(ctx, pod)
	if err != nil {
		listed, found, listErr := mapper.listedPod(ctx, pod)

		if listErr == nil && noLongerRuns(pod, listed, found) {
			logger.V(2).Info("Did not write the device annotation: the pod no longer exists, has ended or terminates")

			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to get the devices of the pod: %w", errors.Join(err, listErr))
	}

	deviceAnnotation, err := mapper.deviceAnnotation(ctx, podResources)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the device annotation of the pod: %w", err)
	}

	return reconcile.Result{}, mapper.updateAnnotation(ctx, pod, deviceAnnotation)
}

// listedPod returns the pod with the namespace and the name of pod in a new list of the kubelet, and if it is there.
func (mapper *PodDeviceMapper) listedPod(ctx context.Context, pod KubeletPod) (KubeletPod, bool, error) {
	pods, err := mapper.kubelet.ListPods(ctx)
	if err != nil {
		return KubeletPod{}, false, fmt.Errorf("failed to list the pods of the kubelet: %w", err)
	}

	for _, listed := range pods {
		if listed.Namespace == pod.Namespace && listed.Name == pod.Name {
			return listed, true, nil
		}
	}

	return KubeletPod{}, false, nil
}

// noLongerRuns reports whether listed, from a new list of the kubelet, shows the pod gone, replaced, ended or deleted.
func noLongerRuns(pod, listed KubeletPod, found bool) bool {
	return !found || listed.UID != pod.UID || hasEnded(listed.Phase) || listed.Terminating
}

// hasEnded reports whether a pod in the phase has ended: it succeeded or failed.
func hasEnded(phase corev1.PodPhase) bool {
	return phase == corev1.PodSucceeded || phase == corev1.PodFailed
}

// updateAnnotation patches the device annotation of the pod to deviceAnnotation when it differs, or removes it for nil.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper.updateAnnotations
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper.patchPodWithRetry
func (mapper *PodDeviceMapper) updateAnnotation(
	ctx context.Context,
	pod KubeletPod,
	deviceAnnotation *devices.DeviceAnnotation,
) error {
	logger := klog.FromContext(ctx)

	patch, err := getPatchRequestForPod(ctx, pod, deviceAnnotation)
	if err != nil {
		return fmt.Errorf("failed to get the patch of the pod: %w", err)
	}

	if patch == nil {
		logger.V(4).Info("Did not write the device annotation: it is current")

		return nil
	}

	_, err = mapper.clientset.CoreV1().
		Pods(pod.Namespace).
		Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
	if apierrors.IsNotFound(err) {
		logger.V(2).Info("Did not write the device annotation: the pod no longer exists")

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to patch the device annotation of the pod: %w", err)
	}

	return nil
}

// deviceAnnotation returns the device annotation of the pod, or nil for no device of a kind or an unresolved device.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: kubeletGRPClient.ListPodResources
func (mapper *PodDeviceMapper) deviceAnnotation(
	ctx context.Context,
	podResources *podresourcesv1.PodResources,
) (*devices.DeviceAnnotation, error) {
	allocation := mapper.collectAllocation(podResources)

	var resolved map[draDevice]string

	if len(allocation.draDevices) > 0 {
		var err error

		resolved, err = mapper.resolver.resolve(ctx, allocation.draDevices)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve the DRA devices: %w", err)
		}
	}

	return allocation.annotation(ctx, resolved), nil
}

// collectAllocation returns the devices of the pod that the mapper records: device-plugin IDs, and DRA devices.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: kubeletGRPClient.collectAllocations
func (mapper *PodDeviceMapper) collectAllocation(podResources *podresourcesv1.PodResources) *podAllocation {
	allocation := &podAllocation{devices: make(map[string][]string)}

	for _, container := range podResources.GetContainers() {
		for _, device := range container.GetDevices() {
			if mapper.filter.resourceNames[device.GetResourceName()] {
				allocation.addDevicePluginIDs(mapper.filter, device.GetResourceName(), device.GetDeviceIds())
			}
		}

		for _, claim := range container.GetDynamicResources() {
			for _, resource := range claim.GetClaimResources() {
				if _, ok := mapper.filter.attributeByDriver[resource.GetDriverName()]; !ok {
					continue
				}

				allocation.draDevices = append(allocation.draDevices, draDevice{
					driver: resource.GetDriverName(),
					pool:   resource.GetPoolName(),
					name:   resource.GetDeviceName(),
				})
			}
		}
	}

	return allocation
}

// getPatchRequestForPod returns the merge patch that changes the annotation of pod to deviceAnnotation, or nil.
// NVSentinel: pod-device-mapper/pkg/mapper/mapper.go: podDeviceMapper.getPatchRequestForPod
func getPatchRequestForPod(
	ctx context.Context,
	pod KubeletPod,
	deviceAnnotation *devices.DeviceAnnotation,
) ([]byte, error) {
	logger := klog.FromContext(ctx)

	if deviceAnnotation == nil {
		if !pod.HasAnnotation {
			return nil, nil
		}

		logger.V(2).Info("Removing the device annotation of the pod: it has no device of a kind, or a DRA device of " +
			"the pod has no value yet")

		return annotationPatch(nil)
	}

	deviceAnnotationJSON, err := json.Marshal(deviceAnnotation)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal the device annotation: %w", err)
	}

	if pod.HasAnnotation && string(deviceAnnotationJSON) == pod.Annotation {
		return nil, nil
	}

	logger.V(2).Info("Updating the device annotation of the pod", "annotation", string(deviceAnnotationJSON))

	return annotationPatch(string(deviceAnnotationJSON))
}

// annotationPatch returns the merge patch that sets the device annotation to value, or removes it for nil.
func annotationPatch(value any) ([]byte, error) {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]any{
				devices.PodDeviceAnnotationName: value,
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal the patch: %w", err)
	}

	return patch, nil
}
