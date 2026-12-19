package framework

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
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

const (
	// TokenAudience is the audience of the tokens of the callers of the incident gRPC API: the default of the chart
	// value apiserver.grpc.tokenAudience.
	TokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

	// ReporterServiceAccount is the service account of the reports of the tests, in Namespace. The Tiltfile creates
	// it with E2E=1, and the chart allowlists it: a privileged caller, which reports for the KWOK nodes and the
	// worker nodes.
	ReporterServiceAccount = "e2e-incident-reporter"

	// ReporterPod is the pause pod of ReporterServiceAccount, in Namespace. The Tiltfile creates it with E2E=1, on the
	// control plane node. The apiserver takes a privileged account only with the token of a scheduled pod. Thus the
	// reports send a token that is bound to this pod.
	ReporterPod = "e2e-incident-reporter"

	// caConfigMap is the ConfigMap of the chart with the CA bundle of the certificate of the apiserver.
	caConfigMap = "apiserver-ca"

	// serverName is the DNS name of the certificate of the apiserver that the client checks. The client connects
	// through a port forward, so the address does not have the name.
	serverName = "apiserver." + Namespace + ".svc"

	// tokenLifetime is the lifetime of the token of the reports, and tokenMargin the time before its expiry when the
	// client gets a new token.
	tokenLifetime = time.Hour
	tokenMargin   = 5 * time.Minute
)

var getOptions = metav1.GetOptions{}

// IncidentClient sends incidents to the incident gRPC API of the apiserver, through a port forward to a pod of the
// apiserver. It checks the certificate of the apiserver with the CA bundle of the chart. It sends a token of
// ReporterServiceAccount from the TokenRequest API, bound to ReporterPod as the kubelet binds the token of a projected
// volume.
// NVSentinel: tests/helpers/platform_connector_deployment.go: PlatformConnectorConn
// NVSentinel: tilt/simple-health-client/main.go: main
type IncidentClient struct {
	config    *rest.Config
	clientset kubernetes.Interface

	mu     sync.Mutex
	stop   chan struct{}
	conn   *grpc.ClientConn
	client incidentv1.IncidentServiceV1Client

	// token is the token of ReporterPod, until expires.
	token   string
	expires time.Time
}

// Report sends the incidents in one batch, as ReporterServiceAccount. When the apiserver is not available, for
// example after a restart of its pod, Report connects to a new pod and sends the batch again. The apiserver applies a
// batch again with no change. The apiserver also replies Unavailable for a Node that does not exist, and for an
// Incident of an earlier Node with the same name. Then the second batch fails too, and Report returns its error.
// NVSentinel: tests/helpers/platform_connector_deployment.go: SendBatchToPlatformConnector
func (r *IncidentClient) Report(ctx context.Context, incidents ...*incidentv1.Incident) error {
	token, err := r.reporterToken(ctx)
	if err != nil {
		return err
	}

	return r.ReportAs(ctx, token, incidents...)
}

// ReportAs sends the incidents in one batch with the token, or with no token for an empty token. It sends the batch
// again on a new connection after Unavailable, as Report does.
func (r *IncidentClient) ReportAs(ctx context.Context, token string, incidents ...*incidentv1.Incident) error {
	batch := &incidentv1.Incidents{Version: 1, Incidents: incidents}

	var opts []grpc.CallOption
	if token != "" {
		opts = append(opts, grpc.PerRPCCredentials(bearer(token)))
	}

	var err error

	for range 2 {
		var c incidentv1.IncidentServiceV1Client

		c, err = r.connect(ctx)
		if err != nil {
			return err
		}

		_, err = c.Report(ctx, batch, opts...)
		if status.Code(err) != codes.Unavailable {
			return err
		}

		r.Close()
	}

	return fmt.Errorf("report the incidents to the apiserver: %w", err)
}

// PodToken returns a token of the service account of the pod for TokenAudience. The token is bound to the pod, as the
// kubelet gets it for a projected volume. The apiserver takes its caller as node-local, on the node of the pod, but
// for an allowlisted service account as privileged.
func (r *IncidentClient) PodToken(ctx context.Context, pod *corev1.Pod) (string, error) {
	request, err := r.podToken(ctx, pod)
	if err != nil {
		return "", err
	}

	return request.Status.Token, nil
}

// podToken requests a token of the service account of the pod for TokenAudience, bound to the pod, with the lifetime
// tokenLifetime.
func (r *IncidentClient) podToken(ctx context.Context, pod *corev1.Pod) (*authenticationv1.TokenRequest, error) {
	seconds := int64(tokenLifetime.Seconds())

	request, err := r.clientset.CoreV1().ServiceAccounts(pod.Namespace).CreateToken(ctx, pod.Spec.ServiceAccountName,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{TokenAudience},
			ExpirationSeconds: &seconds, BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod",
				APIVersion: "v1", Name: pod.Name, UID: pod.UID}}}, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("request a token of the pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	return request, nil
}

// reporterToken returns a token of ReporterServiceAccount for TokenAudience, bound to ReporterPod. It gets a new one
// before the expiry. A token of a pod with no node gets PermissionDenied, so the pod must have a node.
func (r *IncidentClient) reporterToken(ctx context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.token != "" && time.Until(r.expires) > tokenMargin {
		return r.token, nil
	}

	pod, err := r.clientset.CoreV1().Pods(Namespace).Get(ctx, ReporterPod, getOptions)
	if err != nil {
		return "", fmt.Errorf("read the pod %s/%s of the reports: start the environment with E2E=1, which creates "+
			"it: %w", Namespace, ReporterPod, err)
	}

	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("the pod %s/%s of the reports has no node: the scheduler did not bind it", Namespace,
			ReporterPod)
	}

	request, err := r.podToken(ctx, pod)
	if err != nil {
		return "", err
	}

	r.token, r.expires = request.Status.Token, request.Status.ExpirationTimestamp.Time

	return r.token, nil
}

// bearer is a token, as gRPC credentials of one call. gRPC sends it only over TLS.
type bearer string

// GetRequestMetadata returns the authorization header of the token.
func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (bearer) RequireTransportSecurity() bool {
	return true
}

// transportCredentials returns the TLS credentials that check the certificate of the apiserver with the CA bundle of
// the chart, for the name of its Service.
func (r *IncidentClient) transportCredentials(ctx context.Context) (credentials.TransportCredentials, error) {
	configMap, err := r.clientset.CoreV1().ConfigMaps(Namespace).Get(ctx, caConfigMap, getOptions)
	if err != nil {
		return nil, fmt.Errorf("read the CA bundle of the apiserver in the ConfigMap %s/%s: %w", Namespace,
			caConfigMap, err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(configMap.Data["ca.crt"])) {
		return nil, fmt.Errorf("the ConfigMap %s/%s has no PEM certificate in ca.crt", Namespace, caConfigMap)
	}

	return credentials.NewTLS(&tls.Config{RootCAs: roots, ServerName: serverName, MinVersion: tls.VersionTLS12}),
		nil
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

	transport, err := r.transportCredentials(ctx)
	if err != nil {
		return nil, err
	}

	pod, port, err := r.readyPod(ctx)
	if err != nil {
		return nil, err
	}

	stop := make(chan struct{})

	local, err := forward(r.config, r.clientset, pod, port, stop)
	if err != nil {
		close(stop)
		return nil, err
	}

	address := fmt.Sprintf("127.0.0.1:%d", local)

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(transport))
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

// forward starts a port forward from a free local port to port of the pod in Namespace, and returns the local port.
// The forward stops when stop closes. It uses WebSockets, or SPDY when the API server does not support them, as kubectl
// does.
// NVSentinel: tests/helpers/kube.go: PortForwardPod
func forward(config *rest.Config, clientset kubernetes.Interface, pod string, port int32, stop chan struct{}) (uint16,
	error) {
	url := clientset.CoreV1().RESTClient().Post().Resource("pods").Namespace(Namespace).Name(pod).
		SubResource("portforward").URL()

	transport, upgrader, err := spdy.RoundTripperFor(config)
	if err != nil {
		return 0, fmt.Errorf("create the SPDY transport: %w", err)
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, url)

	websocket, err := portforward.NewSPDYOverWebsocketDialer(url, config)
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
