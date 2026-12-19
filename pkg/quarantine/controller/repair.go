package controller

// This file finds the parts of a quarantine that the Node lacks. For a quarantine that holds, step 4 applies them
// again: the repair. The status of the Incident is the source of truth, and step 4 keeps the Node in line with it, as
// a level-triggered controller does. Step 1 of the pass of fault-quarantine cancels the quarantine instead
// (cancelSession in nodestore_loop.go).

import (
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// missingParts returns the parts of the quarantine q that node lacks: the cordon of a quarantine that cordons the
// node, each taint with its key, effect and value, and each label with its value. The repair applies the record as it
// is, also the cordon and the taints that the node had before the quarantine.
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
