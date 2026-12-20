package nodeconditions

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// execute is step 4: it applies the wanted conditions to the status of the Node, and sends nothing with no Node.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.readAndUpdateNode
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: conditionsPatch
func (r *Reconciler) execute(ctx context.Context, d decision) error {
	if d.node == "" {
		return nil
	}

	apply := corev1ac.Node(d.node)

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

	err := r.client.Status().Apply(ctx, apply, client.FieldOwner(Name), client.ForceOwnership)
	if apierrors.IsNotFound(err) {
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

// sameConditions reports whether current and wanted have the same conditions, in any order and with any times.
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
