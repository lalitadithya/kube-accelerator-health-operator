package cache

import (
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// entryTypes are the entry types of an Incident, which the incident controller sets as Node conditions.
var entryTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
	incidentv1alpha1.IncidentTypeNodeGroupFailed,
	incidentv1alpha1.IncidentTypeNodeGroupDegraded,
}

// conditionsField is the JSON name of the conditions in the status of a Node.
const conditionsField = "conditions"

// nodeTransform returns the transform that keeps of a Node the fields that any controller reads, for keys.
// NVSentinel: node-drainer/pkg/informers/informers.go: nodeTransform
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func nodeTransform(keys nodecache.Keys) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return nil, fmt.Errorf("expected a Node, got %T", obj)
		}

		// needed by each controller: the identity
		kept := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            node.Name,
				UID:             node.UID,
				ResourceVersion: node.ResourceVersion,
			},
		}

		// needed by the Node rules of quarantine, drainer, remediation and lifecycle: the metadata that a rule can read
		if keys.HasNodeRule() {
			kept.ObjectMeta = *node.ObjectMeta.DeepCopy()
			kept.ManagedFields = nil
		}

		// needed by the Node rules of quarantine, drainer and remediation, and by quarantine and incident for their labels
		kept.Labels = keptMap(node.Labels, keys.PruneLabels(), keys.RetainLabels(node.Labels), keys.HasNodeRule())
		kept.Annotations = keptMap(
			node.Annotations,
			keys.PruneAnnotations(),
			keys.RetainAnnotations(node.Annotations),
			keys.HasNodeRule(),
		)

		// needed by quarantine (the cordon and the taints), lifecycle (the gate taint) and the Node rules
		kept.Spec = *node.Spec.DeepCopy()

		status, err := keptStatus(&node.Status, keys)
		if err != nil {
			return nil, fmt.Errorf("failed to keep the status of the Node %s: %w", node.Name, err)
		}

		kept.Status = status

		return kept, nil
	}
}

// keptStatus returns the fields of status that the NewNode rules of keys read, and the conditions of the controllers.
func keptStatus(status *corev1.NodeStatus, keys nodecache.Keys) (corev1.NodeStatus, error) {
	var kept corev1.NodeStatus

	// needed by the NewNode rules of lifecycle: the fields of the status that they read
	if keys.ReadsStatus() {
		content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(status)
		if err != nil {
			return kept, fmt.Errorf("failed to convert the status: %w", err)
		}

		for field := range content {
			if !keys.KeepsStatus(field) {
				delete(content, field)
			}
		}

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(content, &kept); err != nil {
			return kept, fmt.Errorf("failed to convert the kept fields of the status: %w", err)
		}
	}

	if keys.KeepsStatus(conditionsField) {
		return kept, nil
	}

	// needed by incident: the conditions of the entry types; by lifecycle: the condition NewNodeValidated
	for _, condition := range status.Conditions {
		entryCondition := slices.Contains(entryTypes, incidentv1alpha1.IncidentType(condition.Type))
		newNodeCondition := condition.Type == incidentv1alpha1.NodeConditionNewNodeValidated

		if entryCondition || newNodeCondition {
			kept.Conditions = append(kept.Conditions, condition)
		}
	}

	return kept, nil
}

// keptMap returns a copy of source when prune is false, else retained, or nil for an empty retained with no Node rule.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func keptMap(source map[string]string, prune bool, retained map[string]string, hasNodeRule bool) map[string]string {
	if !prune {
		return maps.Clone(source)
	}

	if len(retained) > 0 || hasNodeRule {
		return retained
	}

	return nil
}
