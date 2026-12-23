package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// retryPolicy is the gRPC service config that sends a call again after UNAVAILABLE: 5 tries, a backoff of 0.1 to 2 s.
var retryPolicy = fmt.Sprintf(`{"methodConfig": [{"name": [{"service": %q}], "retryPolicy": {"maxAttempts": 5, `+
	`"initialBackoff": "0.1s", "maxBackoff": "2s", "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}}]}`,
	incidentv1.IncidentServiceV1_ServiceDesc.ServiceName)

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

	nodeName := flag.String("node-name", os.Getenv("NODE_NAME"),
		"Set the node of the annotation.")
	annotation := flag.String("annotation", "health-check-client/incident",
		"Set the node annotation that holds the incident, as JSON.")
	address := flag.String("address", "apiserver.kube-accelerator-health-operator.svc:50051",
		"Set the address of the incident gRPC API: the apiserver, or a unix target of the socket of the node-agent.")
	caFile := flag.String("ca-file", "/var/run/incident-service/ca.crt",
		"Set the CA bundle that checks the certificate of the apiserver.")
	tokenFile := flag.String("token-file", "/var/run/incident-service/token",
		"Set the file of the pod token for the audience of the apiserver.")
	once := flag.Bool("once", false,
		"Read the annotation once, as a preflight check: report its incident and exit 1, or exit 0 with no incident.")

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

	options, err := credentialsOf(*address, *caFile, *tokenFile)
	if err != nil {
		klog.Fatalf("Failed to make the credentials of the gRPC API: %v", err)
	}

	conn, err := grpc.NewClient(*address, append(options, grpc.WithDefaultServiceConfig(retryPolicy))...)
	if err != nil {
		klog.Fatalf("Failed to create the client of the gRPC API: %v", err)
	}
	defer func() { _ = conn.Close() }()

	r := &reporter{
		node:       *nodeName,
		annotation: *annotation,
		incidents:  incidentv1.NewIncidentServiceV1Client(conn),
	}

	clientset := kubernetes.NewForConfigOrDie(config)

	if *once {
		return r.check(ctx, clientset)
	}

	factory := informers.NewSharedInformerFactoryWithOptions(clientset, 30*time.Second,
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			options.FieldSelector = fields.OneTermEqualSelector("metadata.name", *nodeName).String()
		}))

	_, err = factory.Core().V1().Nodes().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { r.report(ctx, obj) },
		UpdateFunc: func(_, obj any) { r.report(ctx, obj) },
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

	return []grpc.DialOption{grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(tokenFromFile(tokenFile))}, nil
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

// reporter reports the incident annotation of a node to the incident gRPC API, from the one goroutine of the informer.
type reporter struct {
	// node is the name of the node.
	node string
	// annotation is the key of the annotation that holds the incident.
	annotation string
	// incidents is the client of the incident gRPC API.
	incidents incidentv1.IncidentServiceV1Client

	// reported is the last annotation value that the client reported, or that holds no incident.
	reported string
}

// report reports the incident in the annotation of the node obj, once for each value of the annotation.
func (r *reporter) report(ctx context.Context, obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}

	value := node.Annotations[r.annotation]
	if value == "" {
		r.reported = ""
		return
	}

	if value == r.reported {
		return
	}

	incident, err := r.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", r.node, "annotation", r.annotation)
		r.reported = value

		return
	}

	if err := r.send(ctx, incident); err != nil {
		klog.ErrorS(err, "Failed to report the incident, retrying at the next resync", "node", r.node)
		return
	}

	r.reported = value

	klog.InfoS("Reported the incident", "node", r.node, "reason", incident.GetReason(), "status", incident.GetStatus(),
		"dryRun", incident.GetDryRun())
}

// check reads the annotation of the node once, reports its incident, and returns the exit code of a preflight check.
func (r *reporter) check(ctx context.Context, clientset kubernetes.Interface) int {
	node, err := clientset.CoreV1().Nodes().Get(ctx, r.node, metav1.GetOptions{})
	if err != nil {
		klog.ErrorS(err, "Failed to read the node", "node", r.node)
		return exitError
	}

	value := node.Annotations[r.annotation]
	if value == "" {
		klog.InfoS("The node has no incident: the check passes", "node", r.node, "annotation", r.annotation)
		return exitPassed
	}

	incident, err := r.incidentOf(value)
	if err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", r.node, "annotation", r.annotation)
		return exitError
	}

	if err := r.send(ctx, incident); err != nil {
		klog.ErrorS(err, "Failed to report the incident", "node", r.node)
		return exitError
	}

	klog.InfoS("Reported the incident: the check fails", "node", r.node, "reason", incident.GetReason())

	return exitFailed
}

// incidentOf returns the incident of an annotation value, with an impact on the node when the value names none.
func (r *reporter) incidentOf(value string) (*incidentv1.Incident, error) {
	incident := &incidentv1.Incident{}
	if err := protojson.Unmarshal([]byte(value), incident); err != nil {
		return nil, fmt.Errorf("failed to decode the incident: %w", err)
	}

	if len(incident.GetImpact()) == 0 {
		incident.Impact = []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: r.node},
		}}
	}

	return incident, nil
}

// send reports the incident to the incident gRPC API, in one call of at most 10 seconds.
func (r *reporter) send(ctx context.Context, incident *incidentv1.Incident) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	incidents := &incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{incident}}
	if _, err := r.incidents.Report(ctx, incidents); err != nil {
		return fmt.Errorf("failed to call Report: %w", err)
	}

	return nil
}
