package stage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// firstAttempt is the name suffix of the requests of the first step of a recovery ladder.
const firstAttempt = "a1"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IndexValidationRequestsByNode registers the index ValidationRequestNodeField of the ValidationRequests with indexer.
func IndexValidationRequestsByNode(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &v1alpha1.ValidationRequest{}, ValidationRequestNodeField,
		func(obj client.Object) []string {
			return obj.(*v1alpha1.ValidationRequest).TargetNodeNames()
		}); err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	return nil
}

// IncidentRequest returns the reconcile request of the Incident of a node, which has the name of the node.
func IncidentRequest(node string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: node}}
}

// QueueNewNode queues the Incident of a Node that the watch adds after the start, because the Incident can wait for it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func QueueNewNode(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !e.IsInInitialList {
		q.Add(IncidentRequest(e.Object.GetName()))
	}
}

// RequestName returns the name of the RemediationRequest and the ValidationRequest of the first attempt of incident.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RequestName
func RequestName(incident string) string {
	return boundName(incident+"-"+firstAttempt, validation.DNS1123SubdomainMaxLength)
}

// boundName returns name when it fits in limit, else a cut name with a hash of the full name, unique and deterministic.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: boundName
func boundName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}

	sum := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(sum[:])[:8]
	prefix := strings.TrimRight(name[:limit-len(suffix)-1], "-_.")

	return prefix + "-" + suffix
}

// DeviceNames names the devices of a partial drain for a message, such as "GPU gpu-0, GPU gpu-1".
func DeviceNames(devices []v1alpha1.EntitySelector) string {
	names := make([]string, 0, len(devices))
	for _, device := range devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
}
