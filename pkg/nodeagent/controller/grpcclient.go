package controller

import (
	"context"
	"fmt"
	"os"
	"slices"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
)

// kubeletGRPClient gets the devices of a pod from the PodResources API of the kubelet.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: kubeletGRPClient
type kubeletGRPClient struct {
	// connection is the connection to the socket of the PodResources API.
	connection *grpc.ClientConn
	// podResourcesClient calls the PodResources API.
	podResourcesClient podresourcesv1.PodResourcesListerClient
	// limiter keeps the calls at podResourcesQPS, one at a time.
	limiter *rate.Limiter
}

// newKubeletGRPClient returns a client of the PodResources API at socket, which must exist.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: NewKubeletGRPClient
func newKubeletGRPClient(socket string) (*kubeletGRPClient, error) {
	if _, err := os.Stat(socket); err != nil {
		return nil, fmt.Errorf("failed to find the PodResources socket: %w", err)
	}

	connection, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of %s: %w", socket, err)
	}

	return &kubeletGRPClient{
		connection:         connection,
		podResourcesClient: podresourcesv1.NewPodResourcesListerClient(connection),
		limiter:            rate.NewLimiter(podResourcesQPS, 1),
	}, nil
}

// GetPodResources returns the containers of the pod with their devices, from Get of the PodResources API.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: kubeletGRPClient.ListPodResources
func (client *kubeletGRPClient) GetPodResources(
	ctx context.Context,
	pod KubeletPod,
) (*podresourcesv1.PodResources, error) {
	if err := client.limiter.Wait(ctx); err != nil {
		return nil, fmt.Errorf("failed to wait for the rate limit of the PodResources API: %w", err)
	}

	response, err := client.podResourcesClient.Get(ctx, &podresourcesv1.GetPodResourcesRequest{
		PodName:      pod.Name,
		PodNamespace: pod.Namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to call Get of the PodResources API: %w", err)
	}

	return response.GetPodResources(), nil
}

// sortAndRemoveDuplicateDevices sorts the devices of the annotation, and keeps each device once.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient.go: sortAndRemoveDuplicateDevices
func sortAndRemoveDuplicateDevices(deviceAnnotation *devices.DeviceAnnotation) {
	for resourceName, ids := range deviceAnnotation.Devices {
		slices.Sort(ids)
		deviceAnnotation.Devices[resourceName] = slices.Compact(ids)
	}
}
