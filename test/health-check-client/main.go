package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// retryPolicy is the gRPC service config that sends a call again after UNAVAILABLE: 5 tries, a backoff of 0.1 to 2 s.
var retryPolicy = fmt.Sprintf(
	`{"methodConfig": [{"name": [{"service": %q}], "retryPolicy": {"maxAttempts": 5, `+
		`"initialBackoff": "0.1s", "maxBackoff": "2s", "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}}]}`,
	incidentv1.IncidentServiceV1_ServiceDesc.ServiceName,
)

// refusedCodes are the codes of a refusal that a resend of the same call gets again.
var refusedCodes = []codes.Code{
	codes.InvalidArgument,
	codes.FailedPrecondition,
	codes.PermissionDenied,
	codes.Unimplemented,
}

// The exit codes of the check of --once.
const (
	// exitPassed tells that the node has no incident.
	exitPassed = 0
	// exitFailed tells that the client reported the incident of the node.
	exitFailed = 1
	// exitError tells that the client could not read the node, decode the annotation, or report the incident.
	exitError = 2
)

// main runs the client, and exits with the exit code of run.
func main() {
	os.Exit(run())
}

// run reports each new incident of the annotation of the node, or one with --once, and returns the exit code.
func run() int {
	klog.InitFlags(nil)

	nodeName := flag.String("node-name", os.Getenv("NODE_NAME"), "Set the node of the annotation.")
	annotation := flag.String(
		"annotation",
		"health-check-client/incident",
		"Set the node annotation that holds the incident, as JSON.",
	)
	address := flag.String(
		"address",
		"apiserver.kube-accelerator-health-operator.svc:50051",
		"Set the address of the incident gRPC API: the apiserver, or a unix target of the socket of the node-agent.",
	)
	caFile := flag.String(
		"ca-file",
		"/var/run/incident-service/ca.crt",
		"Set the CA bundle that checks the certificate of the apiserver.",
	)
	tokenFile := flag.String(
		"token-file",
		"/var/run/incident-service/token",
		"Set the file of the pod token for the audience of the apiserver.",
	)
	once := flag.Bool(
		"once",
		false,
		"Read the annotation once, as a preflight check: report its incident and exit 1, or exit 0 with no incident.",
	)

	flag.Parse()

	defer klog.Flush()

	if *nodeName == "" {
		klog.Fatal("--node-name or $NODE_NAME is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	config, err := rest.InClusterConfig()
	if err != nil {
		klog.Fatalf("Failed to load the in-cluster config: %v", err)
	}

	dialOptions, err := credentialsOf(*address, *caFile, *tokenFile)
	if err != nil {
		klog.Fatalf("Failed to make the credentials of the gRPC API: %v", err)
	}

	conn, err := grpc.NewClient(*address, append(dialOptions, grpc.WithDefaultServiceConfig(retryPolicy))...)
	if err != nil {
		klog.Fatalf("Failed to create the client of the gRPC API: %v", err)
	}
	defer func() { _ = conn.Close() }()

	healthAgent := &agent{
		nodeName:   *nodeName,
		annotation: *annotation,
		incidents:  incidentv1.NewIncidentServiceV1Client(conn),
	}

	clientset := kubernetes.NewForConfigOrDie(config)

	if *once {
		return healthAgent.check(ctx, clientset)
	}

	selectNode := informers.WithTweakListOptions(func(options *metav1.ListOptions) {
		options.FieldSelector = fields.OneTermEqualSelector("metadata.name", *nodeName).String()
	})
	factory := informers.NewSharedInformerFactoryWithOptions(clientset, 30*time.Second, selectNode)

	nodeInformer := factory.Core().
		V1().
		Nodes().
		Informer()

	_, err = nodeInformer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { healthAgent.report(ctx, obj) },
		UpdateFunc: func(_, obj any) { healthAgent.report(ctx, obj) },
	})
	if err != nil {
		klog.Fatalf("Failed to watch node %s: %v", *nodeName, err)
	}

	klog.InfoS("Watching the node", "node", *nodeName, "annotation", *annotation, "address", *address)

	factory.Start(ctx.Done())
	<-ctx.Done()
	factory.Shutdown()

	return exitPassed
}

// credentialsOf returns the credentials of address: none for a unix target, else TLS and the token of the file.
func credentialsOf(address, caFile, tokenFile string) ([]grpc.DialOption, error) {
	if strings.HasPrefix(address, "unix:") {
		return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
	}

	transport, err := transportCredentials(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load the CA bundle of the apiserver: %w", err)
	}

	return []grpc.DialOption{
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(tokenFromFile(tokenFile)),
	}, nil
}

// transportCredentials returns the TLS credentials that check the certificate of the apiserver with the CA bundle.
func transportCredentials(caFile string) (credentials.TransportCredentials, error) {
	bundle, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read the CA bundle %s: %w", caFile, err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		return nil, fmt.Errorf("the file %s has no PEM certificate", caFile)
	}

	return credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}), nil
}

// tokenFromFile is the token in a file, as gRPC credentials that read the file again at each call.
type tokenFromFile string

// GetRequestMetadata returns the authorization header of the token.
func (f tokenFromFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	token, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("failed to read the token: %w", err)
	}

	return map[string]string{"authorization": "Bearer " + strings.TrimSpace(string(token))}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (tokenFromFile) RequireTransportSecurity() bool {
	return true
}

// agent reports the incident annotation of a node to the incident gRPC API, from the one goroutine of the informer.
type agent struct {
	// nodeName is the name of the node.
	nodeName string
	// annotation is the key of the annotation that holds the incident.
	annotation string
	// incidents is the client of the incident gRPC API.
	incidents incidentv1.IncidentServiceV1Client

	// reported is the last annotation value that the client reported, or that holds no incident.
	reported string
}

// report reports the incident in the annotation of the node obj, once for each value of the annotation.
func (a *agent) report(ctx context.Context, obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}

	value := node.Annotations[a.annotation]
	if value == "" {
		a.reported = ""
		return
	}

	if value == a.reported {
		return
	}

	incident, err := a.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", a.nodeName, "annotation", a.annotation)
		a.reported = value

		return
	}

	err = a.send(ctx, incident)

	refused := slices.Contains(refusedCodes, status.Code(err))
	if refused {
		klog.ErrorS(err, "The apiserver refused the incident, so the client does not send it again", "node", a.nodeName)
		a.reported = value

		return
	}

	if err != nil {
		klog.ErrorS(err, "Failed to report the incident, retrying at the next resync", "node", a.nodeName)
		return
	}

	a.reported = value

	klog.InfoS("Reported the incident",
		"node", a.nodeName,
		"reason", incident.GetReason(),
		"status", incident.GetStatus(),
		"dryRun", incident.GetDryRun())
}

// check reads the annotation of the node once, reports its incident, and returns the exit code of a preflight check.
func (a *agent) check(ctx context.Context, clientset kubernetes.Interface) int {
	node, err := clientset.CoreV1().
		Nodes().
		Get(ctx, a.nodeName, metav1.GetOptions{})
	if err != nil {
		klog.ErrorS(err, "Failed to read the node", "node", a.nodeName)
		return exitError
	}

	value := node.Annotations[a.annotation]
	if value == "" {
		klog.InfoS("The node has no incident: the check passes", "node", a.nodeName, "annotation", a.annotation)
		return exitPassed
	}

	incident, err := a.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", a.nodeName, "annotation", a.annotation)
		return exitError
	}

	if err := a.send(ctx, incident); err != nil {
		klog.ErrorS(err, "Failed to report the incident", "node", a.nodeName)
		return exitError
	}

	klog.InfoS("Reported the incident: the check fails", "node", a.nodeName, "reason", incident.GetReason())

	return exitFailed
}

// incidentOf returns the incident of an annotation value, with an impact on the node when the value names none.
func (a *agent) incidentOf(value string) (*incidentv1.Incident, error) {
	incident := &incidentv1.Incident{}
	if err := protojson.Unmarshal([]byte(value), incident); err != nil {
		return nil, fmt.Errorf("failed to decode the incident: %w", err)
	}

	if len(incident.GetImpact()) == 0 {
		incident.Impact = []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: a.nodeName},
		}}
	}

	return incident, nil
}

// send reports the incident to the incident gRPC API, in one call of at most 10 seconds.
func (a *agent) send(ctx context.Context, incident *incidentv1.Incident) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	call := &incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{incident}}
	if _, err := a.incidents.Report(ctx, call); err != nil {
		return fmt.Errorf("failed to call Report: %w", err)
	}

	return nil
}
