package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"
)

// deviceInfo is one device of a container: a device-plugin ID, or a DRA device when driverName is set.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: deviceInfo
type deviceInfo struct {
	// resourceName is the resource name of a device-plugin ID, or the pool of a DRA device.
	resourceName string
	// id is the device-plugin ID, or the name of the DRA device.
	id string
	// driverName is the DRA driver of a DRA device.
	driverName string
}

// testKubelet is the kubelet of a spec: /pods lists the pods of its node in envtest, and Get gives their devices.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: MockPodResourcesServer
type testKubelet struct {
	podresourcesv1.UnimplementedPodResourcesListerServer

	// nodeName is the name of the node of the kubelet.
	nodeName string
	// tokenFile is the token file of the node-agent.
	tokenFile string
	// socket is the socket of the PodResources API.
	socket string
	// server serves the /pods endpoint over HTTPS.
	server *httptest.Server

	// mu guards the fields below.
	mu sync.Mutex
	// token is the token that the /pods endpoint accepts.
	token string
	// pods maps each pod to its containers and their devices.
	pods map[types.NamespacedName]map[string][]deviceInfo
	// podsHook answers a request to /pods in place of the kubelet when it returns true.
	podsHook func(writer http.ResponseWriter, request *http.Request) bool
	// getErr returns the error of a call of Get, or nil for the answer of the kubelet.
	getErr func() error
}

// startKubelet starts the kubelet of a new node, which accepts the token in its token file, until the spec ends.
func startKubelet() *testKubelet {
	GinkgoHelper()

	dir, err := os.MkdirTemp("", "kubelet")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, dir)

	kubelet := &testKubelet{
		nodeName:  uniqueName("node"),
		tokenFile: filepath.Join(dir, "token"),
		socket:    filepath.Join(dir, "kubelet.sock"),
		token:     "token-1",
		pods:      map[types.NamespacedName]map[string][]deviceInfo{},
	}
	Expect(os.WriteFile(kubelet.tokenFile, []byte(kubelet.token+"\n"), 0o600)).To(Succeed())

	kubelet.server = httptest.NewTLSServer(http.HandlerFunc(kubelet.servePods))
	DeferCleanup(kubelet.server.Close)

	listener, err := net.Listen("unix", kubelet.socket)
	Expect(err).NotTo(HaveOccurred())

	grpcServer := grpc.NewServer()
	podresourcesv1.RegisterPodResourcesListerServer(grpcServer, kubelet)

	go func() {
		defer GinkgoRecover()

		Expect(grpcServer.Serve(listener)).To(Succeed())
	}()

	DeferCleanup(grpcServer.Stop)

	return kubelet
}

// allocate gives the devices of each container to the pod of namespace and name.
func (k *testKubelet) allocate(namespace, name string, containers map[string][]deviceInfo) {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.pods[types.NamespacedName{Namespace: namespace, Name: name}] = containers
}

// rotateToken makes the kubelet accept only token, and then writes it to the token file.
func (k *testKubelet) rotateToken(token string) {
	GinkgoHelper()

	k.mu.Lock()
	k.token = token
	k.mu.Unlock()

	Expect(os.WriteFile(k.tokenFile, []byte(token+"\n"), 0o600)).To(Succeed())
}

// setPodsHook makes hook answer the requests to /pods in place of the kubelet when it returns true.
func (k *testKubelet) setPodsHook(hook func(writer http.ResponseWriter, request *http.Request) bool) {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.podsHook = hook
}

// setGetErr makes getErr give the error of each call of Get.
func (k *testKubelet) setGetErr(getErr func() error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	k.getErr = getErr
}

// servePods answers the /pods endpoint with the pods of the node in envtest, for the token of the kubelet.
func (k *testKubelet) servePods(writer http.ResponseWriter, request *http.Request) {
	k.mu.Lock()
	token, hook := k.token, k.podsHook
	k.mu.Unlock()

	if hook != nil && hook(writer, request) {
		return
	}

	wrongPath := request.URL.Path != "/pods"
	wrongToken := request.Header.Get("Authorization") != "Bearer "+token

	if wrongPath || wrongToken {
		http.Error(writer, "Unauthorized", http.StatusUnauthorized)

		return
	}

	pods, err := env.Clientset.CoreV1().
		Pods(metav1.NamespaceAll).
		List(request.Context(), metav1.ListOptions{FieldSelector: "spec.nodeName=" + k.nodeName})
	if err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)

		return
	}

	if err := json.NewEncoder(writer).Encode(pods); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
	}
}

// Get returns the devices of the pod as the PodResources API of a kubelet: an error for a pod that it does not run.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: MockPodResourcesServer.List
func (k *testKubelet) Get(
	ctx context.Context,
	req *podresourcesv1.GetPodResourcesRequest,
) (*podresourcesv1.GetPodResourcesResponse, error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.getErr != nil {
		if err := k.getErr(); err != nil {
			return nil, err
		}
	}

	pod, err := env.Clientset.CoreV1().
		Pods(req.GetPodNamespace()).
		Get(ctx, req.GetPodName(), metav1.GetOptions{})

	runsOnNode := err == nil && pod.Spec.NodeName == k.nodeName
	if !runsOnNode || hasEnded(pod.Status.Phase) {
		return nil, fmt.Errorf("pod %s in namespace %s not found", req.GetPodName(), req.GetPodNamespace())
	}

	podKey := types.NamespacedName{Namespace: req.GetPodNamespace(), Name: req.GetPodName()}
	podResources := &podresourcesv1.PodResources{Name: req.GetPodName(), Namespace: req.GetPodNamespace()}

	for name, devices := range k.pods[podKey] {
		podResources.Containers = append(podResources.Containers, containerResources(name, devices))
	}

	return &podresourcesv1.GetPodResourcesResponse{PodResources: podResources}, nil
}

// containerResources returns the container name with its devices, as the PodResources API gives them.
// NVSentinel: pod-device-mapper/pkg/mapper/grpcclient_test.go: MockPodResourcesServer.List
func containerResources(name string, devices []deviceInfo) *podresourcesv1.ContainerResources {
	container := &podresourcesv1.ContainerResources{Name: name}

	for _, device := range devices {
		if device.driverName != "" {
			container.DynamicResources = append(container.DynamicResources, &podresourcesv1.DynamicResource{
				ClaimName: "claim",
				ClaimResources: []*podresourcesv1.ClaimResource{{
					DriverName: device.driverName,
					PoolName:   device.resourceName,
					DeviceName: device.id,
				}},
			})

			continue
		}

		container.Devices = append(container.Devices, &podresourcesv1.ContainerDevices{
			ResourceName: device.resourceName,
			DeviceIds:    []string{device.id},
		})
	}

	return container
}
