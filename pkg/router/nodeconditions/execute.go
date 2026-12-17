package nodeconditions

// This file is step 4 of a pass: the apply of the conditions to the Node, and the comparisons that skip an apply that
// changes nothing.

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// execute is step 4. It applies the wanted conditions to the Node when they differ from the conditions of the
// controller on the cached Node. A difference of a time alone is no difference: the pass then sends no request. Each
// write of a Node goes to each watcher of the Nodes.
//
// The write is a server-side apply to the status of the Node, with the field manager of the controller. The conditions
// are a list map with the type as key. Thus the apply changes only the conditions of the controller, and keeps the
// conditions of the kubelet and of the other writers. It also removes each condition that the controller applied
// before and now leaves out. It has no resourceVersion, so the writes of the quarantine stage do not make it fail.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.readAndUpdateNode
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: conditionsPatch
func (r *Reconciler) execute(ctx context.Context, d decision) error {
	if d.node == "" || sameConditions(d.current, d.wanted) {
		return nil
	}

	apply := corev1ac.Node(d.node)

	// With no condition, the apply has no status at all. Then the field manager of the controller owns no field, and
	// the API server removes its entry from the managed fields.
	if len(d.wanted) > 0 {
		status := corev1ac.NodeStatus()

		for _, condition := range d.wanted {
			status.WithConditions(corev1ac.NodeCondition().
				WithType(condition.Type).
				WithStatus(condition.Status).
				WithReason(condition.Reason).
				WithMessage(condition.Message).
				WithLastHeartbeatTime(condition.LastHeartbeatTime).
				WithLastTransitionTime(condition.LastTransitionTime))
		}

		apply.WithStatus(status)
	}

	// The apply forces the ownership of the conditions of the controller. Thus it takes back a condition that someone
	// else changed.
	err := r.client.Status().Apply(ctx, apply, client.FieldOwner(Name), client.ForceOwnership)
	if apierrors.IsNotFound(err) {
		// The Node is gone. The event of the Node queues the next pass.
		klog.FromContext(ctx).V(2).Info("Did not apply the conditions: the Node is gone", "node", d.node)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the conditions to the Node %s: %w", d.node, err)
	}

	keysAndValues := []any{"node", d.node}
	for _, condition := range d.wanted {
		keysAndValues = append(keysAndValues, string(condition.Type), condition.Status)
	}

	klog.FromContext(ctx).V(2).Info("Applied the conditions", keysAndValues...)

	return nil
}

// sameConditions reports whether current and wanted have the same conditions, with the same status, reason and
// message. The order and the times do not count.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.processNodeCondition
func sameConditions(current, wanted []corev1.NodeCondition) bool {
	if len(current) != len(wanted) {
		return false
	}

	for _, condition := range wanted {
		if found := findCondition(current, condition.Type); found == nil || !sameCondition(*found, condition) {
			return false
		}
	}

	return true
}

// sameCondition reports whether a and b have the same type, status, reason and message.
func sameCondition(a, b corev1.NodeCondition) bool {
	return a.Type == b.Type && a.Status == b.Status && a.Reason == b.Reason && a.Message == b.Message
}

// findCondition returns the condition of the given type in conditions, or nil.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: findNodeCondition
func findCondition(conditions []corev1.NodeCondition, conditionType corev1.NodeConditionType) *corev1.NodeCondition {
	if i := slices.IndexFunc(conditions, func(c corev1.NodeCondition) bool { return c.Type == conditionType }); i >= 0 {
		return &conditions[i]
	}

	return nil
}

// ownConditions returns the conditions of conditions with a type of the controller: a type of failure of an Incident.
func ownConditions(conditions []corev1.NodeCondition) []corev1.NodeCondition {
	var own []corev1.NodeCondition

	for _, condition := range conditions {
		if slices.Contains(conditionTypes, v1alpha1.IncidentType(condition.Type)) {
			own = append(own, condition)
		}
	}

	return own
}
