package cache

import (
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// failureTypes are the types of failure of an Incident, which the node condition controller sets as Node conditions.
var failureTypes = []v1alpha1.IncidentType{
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
}

// nodeTransform returns the transform that keeps of a Node the fields that any controller reads, for keys.
// NVSentinel: node-drainer/pkg/informers/informers.go: nodeTransform
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func nodeTransform(keys nodecache.Keys) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return nil, fmt.Errorf("expected a Node, got %T", obj)
		}

		// needed by each controller: the identity; needed by lifecycle: the creation time
		kept := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node.Name, UID: node.UID,
			ResourceVersion: node.ResourceVersion, CreationTimestamp: node.CreationTimestamp}}

		// needed by the Node rules of quarantine, drainer and remediation: the metadata that a rule can read
		if keys.HasNodeRule() {
			kept.ObjectMeta = *node.ObjectMeta.DeepCopy()
			kept.ManagedFields = nil
		}

		// needed by the Node rules of quarantine, drainer and remediation, and by quarantine for the label of its rule
		kept.Labels = keptEntries(node.Labels, keys.PruneLabels(), keys.RetainLabels(node.Labels, nil), keys)
		kept.Annotations = keptEntries(node.Annotations, keys.PruneAnnotations(),
			keys.RetainAnnotations(node.Annotations, nil), keys)

		// needed by quarantine (the cordon and the taints), lifecycle (the cordon) and the Node rules
		kept.Spec = *node.Spec.DeepCopy()

		// needed by node conditions: the conditions of the failure types
		for _, condition := range node.Status.Conditions {
			if slices.Contains(failureTypes, v1alpha1.IncidentType(condition.Type)) {
				kept.Status.Conditions = append(kept.Status.Conditions, condition)
			}
		}

		return kept, nil
	}
}

// keptEntries returns all of in when prune is false, else retained, or nil for an empty retained with no Node rule.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func keptEntries(in map[string]string, prune bool, retained map[string]string, keys nodecache.Keys) map[string]string {
	if !prune {
		return maps.Clone(in)
	}

	if len(retained) > 0 || keys.HasNodeRule() {
		return retained
	}

	return nil
}
