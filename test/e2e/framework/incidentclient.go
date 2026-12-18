package framework

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// apiserverSelector selects the pods of the apiserver, which serve the incident gRPC API.
const apiserverSelector = "app.kubernetes.io/component=apiserver"

var getOptions = metav1.GetOptions{}

// IncidentClient sends incidents to the incident gRPC API of the apiserver, through a port forward to a pod of the
// apiserver.
// NVSentinel: tests/helpers/platform_connector_deployment.go: PlatformConnectorConn
// NVSentinel: tilt/simple-health-client/main.go: main
type IncidentClient struct {
	config    *rest.Config
	clientset kubernetes.Interface

	mu     sync.Mutex
	stop   chan struct{}
	conn   *grpc.ClientConn
	client incidentv1.IncidentServiceV1Client
}

// Report sends the incidents in one batch. When the apiserver is not available, for example after a restart of its
// pod, Report connects to a new pod and sends the batch again. The apiserver applies a batch again with no change. The
// apiserver also replies Unavailable for a Node that does not exist, and for an Incident of an earlier Node with the
// same name. Then the second batch fails too, and Report returns its error.
// NVSentinel: tests/helpers/platform_connector_deployment.go: SendBatchToPlatformConnector
func (r *IncidentClient) Report(ctx context.Context, incidents ...*incidentv1.Incident) error {
	batch := &incidentv1.Incidents{Version: 1, Incidents: incidents}

	var err error

	for range 2 {
		var c incidentv1.IncidentServiceV1Client

		c, err = r.connect(ctx)
		if err != nil {
			return err
		}

		_, err = c.Report(ctx, batch)
		if status.Code(err) != codes.Unavailable {
			return err
		}

		r.Close()
	}

	return fmt.Errorf("report the incidents to the apiserver: %w", err)
}

// Close stops the port forward and the connection.
// NVSentinel: tests/helpers/platform_connector_deployment.go: PlatformConnectorConn.Close
func (r *IncidentClient) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
		r.client = nil
	}

	if r.stop != nil {
		close(r.stop)
		r.stop = nil
	}
}

// connect returns the client of the open connection, or opens a new port forward and connection.
// NVSentinel: tests/helpers/platform_connector_deployment.go: DialPlatformConnectorPod
func (r *IncidentClient) connect(ctx context.Context) (incidentv1.IncidentServiceV1Client, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.client != nil {
		return r.client, nil
	}

	pod, port, err := r.readyPod(ctx)
	if err != nil {
		return nil, err
	}

	stop := make(chan struct{})

	local, err := r.forward(pod, port, stop)
	if err != nil {
		close(stop)
		return nil, err
	}

	address := fmt.Sprintf("127.0.0.1:%d", local)

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		close(stop)
		return nil, fmt.Errorf("create the client of the incident gRPC API: %w", err)
	}

	r.stop, r.conn, r.client = stop, conn, incidentv1.NewIncidentServiceV1Client(conn)

	return r.client, nil
}

// readyPod returns a ready pod of the apiserver, and the port of its gRPC API.
// NVSentinel: tests/helpers/platform_connector_deployment.go: GetReadyPlatformConnectorPod
// NVSentinel: tests/helpers/node_drainer.go: podPortByName
func (r *IncidentClient) readyPod(ctx context.Context) (string, int32, error) {
	pods, err := r.clientset.CoreV1().Pods(Namespace).List(ctx, metav1.ListOptions{LabelSelector: apiserverSelector})
	if err != nil {
		return "", 0, fmt.Errorf("list the pods of the apiserver: %w", err)
	}

	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || !podReady(pod) {
			continue
		}

		for _, container := range pod.Spec.Containers {
			for _, port := range container.Ports {
				if port.Name == "grpc" {
					return pod.Name, port.ContainerPort, nil
				}
			}
		}
	}

	return "", 0, errors.New("no pod of the apiserver is ready")
}

// forward starts a port forward from a free local port to port of the pod, and returns the local port. The forward
// stops when stop closes. It uses WebSockets, or SPDY when the API server does not support them, as kubectl does.
// NVSentinel: tests/helpers/kube.go: PortForwardPod
func (r *IncidentClient) forward(pod string, port int32, stop chan struct{}) (uint16, error) {
	url := r.clientset.CoreV1().RESTClient().Post().Resource("pods").Namespace(Namespace).Name(pod).
		SubResource("portforward").URL()

	transport, upgrader, err := spdy.RoundTripperFor(r.config)
	if err != nil {
		return 0, fmt.Errorf("create the SPDY transport: %w", err)
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, url)

	websocket, err := portforward.NewSPDYOverWebsocketDialer(url, r.config)
	if err != nil {
		return 0, fmt.Errorf("create the WebSocket dialer: %w", err)
	}

	dialer = portforward.NewFallbackDialer(websocket, dialer, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})

	ready := make(chan struct{})
	errOut := &strings.Builder{}

	forwarder, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("0:%d", port)},
		stop, ready, io.Discard, errOut)
	if err != nil {
		return 0, fmt.Errorf("create the port forward to the pod %s: %w", pod, err)
	}

	failed := make(chan error, 1)

	go func() { failed <- forwarder.ForwardPorts() }()

	select {
	case <-ready:
	case err := <-failed:
		return 0, fmt.Errorf("forward a port to the pod %s: %w: %s", pod, err, errOut.String())
	}

	ports, err := forwarder.GetPorts()
	if err != nil || len(ports) == 0 {
		return 0, fmt.Errorf("read the port of the port forward to the pod %s: %w", pod, err)
	}

	return ports[0].Local, nil
}

// podReady reports whether the condition Ready of the pod is True.
// NVSentinel: tests/helpers/kube.go: IsPodReady
func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}

	return false
}
