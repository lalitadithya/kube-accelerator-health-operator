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

	"github.com/onsi/ginkgo/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// apiserverSelector selects the pods of the apiserver, which serve the incident gRPC API.
const apiserverSelector = "app.kubernetes.io/component=apiserver"

const (
	// TokenAudience is the audience of the incident gRPC API tokens: the default of apiserver.grpc.tokenAudience.
	TokenAudience = "incident-service.accelerator-health.node.x-k8s.io"

	// AgentServiceAccount is the service account of the reports of the tests in Namespace, with admin-incidents-all.
	AgentServiceAccount = "e2e-incident-reporter"

	// AgentPod is the pause pod of AgentServiceAccount in Namespace: the token of the reports binds to it.
	AgentPod = "e2e-incident-reporter"

	// caConfigMap is the ConfigMap of the chart with the CA bundle of the certificate of the apiserver.
	caConfigMap = "apiserver-ca"

	// serverName is the DNS name of the certificate of the apiserver, which the address of a port forward lacks.
	serverName = "apiserver." + Namespace + ".svc"

	// tokenLifetime is the lifetime of the token of the reports.
	tokenLifetime = time.Hour

	// tokenMargin is the time before the expiry of the token when the client gets a new token.
	tokenMargin = 5 * time.Minute

	// reportTries is the number of the tries of a call that gets Unavailable: a lost race, or a pod that went.
	reportTries = 5

	// reportBackoff is the wait before the second try of a call; each next wait is two times longer.
	reportBackoff = 100 * time.Millisecond
)

// getOptions are the options of the reads of the framework.
var getOptions = metav1.GetOptions{}

// IncidentClient sends incidents to the incident gRPC API of the apiserver, through a port forward to a pod.
// NVSentinel: tests/helpers/platform_connector_deployment.go: PlatformConnectorConn
// NVSentinel: tilt/simple-health-client/main.go: main
type IncidentClient struct {
	// config is the REST config of the cluster.
	config *rest.Config
	// clientset reads the pods and the CA bundle, and requests the tokens.
	clientset kubernetes.Interface

	// mu guards the connection and the token.
	mu sync.Mutex
	// stop closes to stop the port forward.
	stop chan struct{}
	// conn is the gRPC connection through the port forward.
	conn *grpc.ClientConn
	// serviceClient is the client of the incident gRPC API on conn.
	serviceClient incidentv1.IncidentServiceV1Client

	// token is the token of AgentPod, until expires.
	token string
	// expires is the expiry of token.
	expires time.Time
}

// ReportAs sends the incidents of the node with the token in one call, again on a new connection after Unavailable.
// NVSentinel: tests/helpers/platform_connector_deployment.go: SendBatchToPlatformConnector
func (r *IncidentClient) ReportAs(
	ctx context.Context,
	token string,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	call := &incidentv1.Incidents{Version: 1, Incidents: incidents}
	ctx = metadata.AppendToOutgoingContext(ctx, incidentv1.NodeMetadataKey, nodeName)
	auth := grpc.PerRPCCredentials(bearer(token))

	var err error

	wait := reportBackoff

	for range reportTries {
		var serviceClient incidentv1.IncidentServiceV1Client

		serviceClient, err = r.connect(ctx)
		if err != nil {
			return fmt.Errorf("failed to connect to the apiserver: %w", err)
		}

		_, err = serviceClient.Report(ctx, call, auth)
		if err == nil {
			return nil
		}

		if status.Code(err) != codes.Unavailable {
			return fmt.Errorf("failed to call Report: %w", err)
		}

		r.Close()

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for the next try: %w", ctx.Err())
		case <-time.After(wait):
		}

		wait *= 2
	}

	return fmt.Errorf("failed to call Report %d times: %w", reportTries, err)
}

// PodToken returns a token of the service account of the pod for TokenAudience, bound to the pod, and its expiry.
func (r *IncidentClient) PodToken(ctx context.Context, pod *corev1.Pod) (string, time.Time, error) {
	expirationSeconds := int64(tokenLifetime.Seconds())
	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences:         []string{TokenAudience},
			ExpirationSeconds: &expirationSeconds,
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}

	issued, err := r.clientset.CoreV1().
		ServiceAccounts(pod.Namespace).
		CreateToken(ctx, pod.Spec.ServiceAccountName, tokenRequest, metav1.CreateOptions{})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("failed to request a token of the pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	return issued.Status.Token, issued.Status.ExpirationTimestamp.Time, nil
}

// agentToken returns a token of AgentServiceAccount bound to AgentPod, and gets a new one before the expiry.
func (r *IncidentClient) agentToken(ctx context.Context) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.token != "" && time.Until(r.expires) > tokenMargin {
		return r.token, nil
	}

	pod, err := r.clientset.CoreV1().
		Pods(Namespace).
		Get(ctx, AgentPod, getOptions)
	if err != nil {
		return "", fmt.Errorf("failed to read the pod %s/%s of the reports: %w", Namespace, AgentPod, err)
	}

	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("the pod %s/%s of the reports has no node", Namespace, AgentPod)
	}

	token, expires, err := r.PodToken(ctx, pod)
	if err != nil {
		return "", fmt.Errorf("failed to get the token of the pod %s/%s of the reports: %w", Namespace, AgentPod, err)
	}

	r.token, r.expires = token, expires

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

// transportCredentials returns the TLS credentials that check the certificate of the apiserver with the CA bundle.
func (r *IncidentClient) transportCredentials(ctx context.Context) (credentials.TransportCredentials, error) {
	configMap, err := r.clientset.CoreV1().
		ConfigMaps(Namespace).
		Get(ctx, caConfigMap, getOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to read the ConfigMap %s/%s: %w", Namespace, caConfigMap, err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(configMap.Data["ca.crt"])) {
		return nil, fmt.Errorf("the ConfigMap %s/%s has no PEM certificate in ca.crt", Namespace, caConfigMap)
	}

	tlsConfig := &tls.Config{
		RootCAs:    roots,
		ServerName: serverName,
		MinVersion: tls.VersionTLS12,
	}

	return credentials.NewTLS(tlsConfig), nil
}

// Close stops the port forward and the connection.
// NVSentinel: tests/helpers/platform_connector_deployment.go: PlatformConnectorConn.Close
func (r *IncidentClient) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.conn != nil {
		_ = r.conn.Close()
		r.conn = nil
		r.serviceClient = nil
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

	if r.serviceClient != nil {
		return r.serviceClient, nil
	}

	transport, err := r.transportCredentials(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to read the TLS credentials: %w", err)
	}

	podName, port, err := r.readyPod(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to find a ready pod of the apiserver: %w", err)
	}

	stop := make(chan struct{})

	localPort, err := r.forward(podName, port, stop)
	if err != nil {
		close(stop)
		return nil, fmt.Errorf("failed to forward a port to the pod %s: %w", podName, err)
	}

	address := fmt.Sprintf("127.0.0.1:%d", localPort)

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(transport))
	if err != nil {
		close(stop)
		return nil, fmt.Errorf("failed to create the client of the incident gRPC API: %w", err)
	}

	r.stop, r.conn, r.serviceClient = stop, conn, incidentv1.NewIncidentServiceV1Client(conn)

	return r.serviceClient, nil
}

// readyPod returns the name of a ready pod of the apiserver, and the port of its gRPC API.
// NVSentinel: tests/helpers/platform_connector_deployment.go: GetReadyPlatformConnectorPod
// NVSentinel: tests/helpers/node_drainer.go: podPortByName
func (r *IncidentClient) readyPod(ctx context.Context) (string, int32, error) {
	pods, err := r.clientset.CoreV1().
		Pods(Namespace).
		List(ctx, metav1.ListOptions{LabelSelector: apiserverSelector})
	if err != nil {
		return "", 0, fmt.Errorf("failed to list the pods: %w", err)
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

	return "", 0, errors.New("no pod is ready")
}

// forward starts a port forward to port of the pod in Namespace until stop closes, and returns the local port.
// NVSentinel: tests/helpers/kube.go: PortForwardPod
func (r *IncidentClient) forward(podName string, port int32, stop chan struct{}) (uint16, error) {
	portForwardURL := r.clientset.CoreV1().
		RESTClient().
		Post().
		Resource("pods").
		Namespace(Namespace).
		Name(podName).
		SubResource("portforward").
		URL()

	transport, upgrader, err := spdy.RoundTripperFor(r.config)
	if err != nil {
		return 0, fmt.Errorf("failed to create the SPDY transport: %w", err)
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, portForwardURL)

	websocketDialer, err := portforward.NewSPDYOverWebsocketDialer(portForwardURL, r.config)
	if err != nil {
		return 0, fmt.Errorf("failed to create the WebSocket dialer: %w", err)
	}

	dialer = portforward.NewFallbackDialer(websocketDialer, dialer, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})

	ready := make(chan struct{})
	errorOutput := &strings.Builder{}
	addresses := []string{"127.0.0.1"}
	portSpecs := []string{fmt.Sprintf("0:%d", port)}

	forwarder, err := portforward.NewOnAddresses(dialer, addresses, portSpecs, stop, ready, io.Discard, errorOutput)
	if err != nil {
		return 0, fmt.Errorf("failed to create the forwarder: %w", err)
	}

	failed := make(chan error, 1)

	go func() { failed <- forwarder.ForwardPorts() }()

	select {
	case <-ready:
	case err := <-failed:
		ginkgo.GinkgoWriter.Printf("The port forward to the pod %s wrote: %s\n", podName, errorOutput.String())

		return 0, fmt.Errorf("failed to start the forwarder: %w", err)
	}

	forwardedPorts, err := forwarder.GetPorts()
	if err != nil {
		return 0, fmt.Errorf("failed to read the local port of the forwarder: %w", err)
	}

	if len(forwardedPorts) == 0 {
		return 0, errors.New("the forwarder has no local port")
	}

	return forwardedPorts[0].Local, nil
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
