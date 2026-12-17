// Package stage holds the code that the controllers of the pipeline share. Each controller runs its passes in one
// format: five steps, in the same order, with the same names. Thus the controllers look alike, and code from NVSentinel
// goes into the business logic of a step with few changes.
//
// The five steps of a pass, and the unexported method of each controller for each step:
//
//  1. checkPreconditions: read the status of the object, and stop when the pass cannot start. For example, the drain
//     starts only while the quarantine holds the node. Only this step handles a cancellation or a finalizer.
//  2. decide: evaluate the policy in the business logic, and return the decision: the section of the stage in the
//     status, such as the drain section. Return the recorded section when the stage has a decision. The decision has no
//     condition.
//  3. persistDecision: record a decision that differs from the recorded section, with server-side apply. The write
//     ends the pass, and its event queues the next pass. A controller that needs a fast response, such as the
//     quarantine, skips this step.
//  4. execute: act on the decision in the business logic, and return the condition of the stage. A condition with no
//     type means that there is nothing to record.
//  5. persistCondition: record a condition whose status, reason or message changed, with server-side apply.
//
// Steps 1 and 2 change nothing in the cluster, apart from the finalizer and the record of a cancellation in step 1.
// Each other change, such as a Node update, a request or an eviction, is a decision of step 2 that step 4 executes.
//
// The Reconcile method of each controller reads the object, and calls the five methods in the same block of code. The
// block checks whether the decision or the condition changed. Each controller has its own copy of the block, with no
// generic runner and no shared type. A generic runner can come later, when the number of controllers or of bugs asks
// for it.
//
// A pass takes one action at most: one write of a decision, or one execution with the write of its condition. No step
// waits: a pass returns its error, and the rate limiter of the controller runs it again. A pass that waits for a
// change ends, and a watch queues the next pass. Only a deadline, such as a timeout, uses a requeue.
//
// Each change is a server-side apply with the field manager of the controller. The comments at the place name each
// exception, such as the taints of a Node, an atomic list, and the evictions of the drain.
//
// The package also has the watch handlers of the Nodes, and the index of the ValidationRequests by node. It also has
// the name of the requests of an Incident, and the names of the devices of a drain for the messages.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// firstAttempt is the name suffix of the requests of the first step of a recovery ladder, as in the design document.
// The stages run only the first step yet.
const firstAttempt = "a1"

// QuarantineEnded is the cause in the message of a stage that stops because the quarantine of its node ended. The
// quarantine ends only when the quarantine stage releases the node.
const QuarantineEnded = "the quarantine of the node ended"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IndexValidationRequestsByNode registers the index ValidationRequestNodeField with indexer. The lifecycle stage reads
// the requests that share a node with it.
func IndexValidationRequestsByNode(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &v1alpha1.ValidationRequest{}, ValidationRequestNodeField,
		func(obj client.Object) []string {
			return obj.(*v1alpha1.ValidationRequest).TargetNodeNames()
		}); err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	return nil
}

// IncidentRequest returns the reconcile request of the Incident of a node. The router names the Incident of a node
// after the node.
func IncidentRequest(node string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Name: node}}
}

// QueueNewNode queues the Incident of a Node that the watch adds after the start: it can be the node of an Incident
// that no pass could act on yet.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.setupNodeTriggers
func QueueNewNode(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !e.IsInInitialList {
		q.Add(IncidentRequest(e.Object.GetName()))
	}
}

// NodeReplaced reports whether the update e is of a Node that someone created again with the same name. A relist
// delivers such a Node as an update.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
func NodeReplaced(e event.UpdateEvent) bool {
	return e.ObjectOld.GetUID() != e.ObjectNew.GetUID()
}

// RequestName returns the name of the requests of the first step of the recovery ladder of the Incident named
// incident: its RemediationRequest and its ValidationRequest. The design document gives both the same name, because a
// remediation and its revalidation are one attempt. The name comes from the Incident only, so each pass finds the
// request of an earlier pass. A name of more than 253 characters gets a hash in place of its end (see boundName).
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RequestName
func RequestName(incident string) string {
	return boundName(incident+"-"+firstAttempt, validation.DNS1123SubdomainMaxLength)
}

// boundName returns name when it has at most limit characters. Else it cuts name, and adds a hash of the full name, so
// the result stays unique, deterministic and ends in an alphanumeric character.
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
