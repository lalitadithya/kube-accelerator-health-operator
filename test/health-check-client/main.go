// Command health-check-client is a health check for the development
// environment. A DaemonSet runs it on each worker node. It watches an
// annotation of its node, and reports the incident in the annotation to the
// incident gRPC API of the apiserver after each change.
//
// The annotation holds one `Incident` message of the IncidentServiceV1 API, as
// JSON. This example reports a node fault:
//
//	kubectl annotate node accelerator-health-worker --overwrite health-check-client/incident='{
//	  "reason": "DeviceFellOffBus", "status": "CRITICAL",
//	  "recoveryLadder": [{"scope": "NODE", "suggestedAction": "REBOOT"}]}'
//
// When the incident has no agent, the client sets the agent
// health-check-client. When the incident has no impact, the client reports a
// fault of the node: the impact has the component kind node, and the node name
// as identifier and as node. The impact of a device fault names the device and
// the node that has it:
//
//	kubectl annotate node accelerator-health-worker2 --overwrite health-check-client/incident='{
//	  "reason": "GpuDoubleBitEccError", "status": "CRITICAL",
//	  "impact": {"scope": "DEVICE", "componentKind": "GPU", "id": "gpu-1a2b", "node": "accelerator-health-worker2"},
//	  "recoveryLadder": [{"scope": "DEVICE", "suggestedAction": "COMPONENT_RESET"}]}'
package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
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

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

const agent = "health-check-client"

func main() {
	klog.InitFlags(nil)

	nodeName := flag.String("node-name", os.Getenv("NODE_NAME"),
		"The node of the annotation. The default is $NODE_NAME.")
	annotation := flag.String("annotation", "health-check-client/incident",
		"The node annotation that holds the incident, as JSON.")
	address := flag.String("address", "apiserver.kube-accelerator-health-operator.svc:50051",
		"The address of the incident gRPC API of the apiserver.")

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

	// The apiserver serves the gRPC API in plaintext in development mode.
	conn, err := grpc.NewClient(*address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		klog.Fatalf("Failed to create the client of the gRPC API: %v", err)
	}
	defer func() { _ = conn.Close() }()

	r := &reporter{
		node:       *nodeName,
		annotation: *annotation,
		incidents:  incidentv1.NewIncidentServiceV1Client(conn),
	}

	// The informer watches only this node. Its resync calls the handler again
	// every 30 seconds, so the client sends a failed report again.
	factory := informers.NewSharedInformerFactoryWithOptions(kubernetes.NewForConfigOrDie(config), 30*time.Second,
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
}

// reporter reports the incident annotation of a node to the incident gRPC API.
// The informer calls it from one goroutine, so it needs no lock.
type reporter struct {
	node       string
	annotation string
	incidents  incidentv1.IncidentServiceV1Client

	// reported is the last annotation value that the client reported, or that
	// holds no incident. The client handles each value once.
	reported string
}

func (r *reporter) report(ctx context.Context, obj any) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return
	}

	value := node.Annotations[r.annotation]
	if value == "" {
		// The annotation is gone. When the same value comes back, the client
		// reports it again.
		r.reported = ""
		return
	}

	if value == r.reported {
		return
	}

	incident := &incidentv1.Incident{}
	if err := protojson.Unmarshal([]byte(value), incident); err != nil {
		klog.ErrorS(err, "The annotation does not hold an incident", "node", r.node, "annotation", r.annotation)
		r.reported = value

		return
	}

	if incident.GetAgent() == "" {
		incident.Agent = agent
	}

	if incident.GetImpact() == nil {
		incident.Impact = &incidentv1.Impact{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: "node",
			Identifier:    &incidentv1.Impact_Name{Name: r.node},
			Node:          r.node,
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	incidents := &incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{incident}}
	if _, err := r.incidents.Report(ctx, incidents); err != nil {
		klog.ErrorS(err, "Failed to report the incident, retrying at the next resync", "node", r.node)
		return
	}

	r.reported = value

	klog.InfoS("Reported the incident", "node", r.node, "reason", incident.GetReason(), "status", incident.GetStatus())
}
