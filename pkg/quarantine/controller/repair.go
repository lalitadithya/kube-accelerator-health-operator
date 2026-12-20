package controller

import (
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// missingParts returns the parts of q that node lacks: its cordon, and each taint and label with its value.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.DetectManualChange
func missingParts(node *v1.Node, q *v1alpha1.QuarantineStatus) []string {
	var missing []string

	if q.Cordoned && !node.Spec.Unschedulable {
		missing = append(missing, "cordon")
	}

	for _, want := range q.Taints {
		if !slices.ContainsFunc(node.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == want.Key && t.Effect == want.Effect && t.Value == want.Value
		}) {
			missing = append(missing, fmt.Sprintf("taint %s=%s:%s", want.Key, want.Value, want.Effect))
		}
	}

	for _, want := range q.Labels {
		if value, found := node.Labels[want.Key]; !found || value != want.Value {
			missing = append(missing, fmt.Sprintf("label %s=%s", want.Key, want.Value))
		}
	}

	return missing
}
