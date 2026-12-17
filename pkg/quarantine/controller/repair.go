package controller

// This file applies a quarantine that holds again when the Node lacks a part of it: the repair. The status of the
// Incident is the source of truth, and step 4 keeps the Node in line with it, as a level-triggered controller does.
// Step 1 of the pass of fault-quarantine cancels the quarantine instead (cancelSession in nodestore_loop.go).

import (
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// repairQuarantine applies the recorded quarantine of the Incident again to node, while a circuit breaker stops the
// decision. The record does not change, so the step writes no status. It never applies a start or a growth that the
// breaker stops: only the record. A release, a nil decision, gets no repair: the release changes the Node itself.
//
// The circuit breakers do not stop a repair, and a repair is not a cordon event of their window. The breakers stop the
// decisions that change a quarantine: the start, the growth, the release, the pause, the hold and the resume. A repair
// restores a quarantine that holds.
func (r *Reconciler) repairQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	decision *v1alpha1.QuarantineStatus) error {
	q := incident.Status.Quarantine
	if decision == nil || q == nil || !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return nil
	}

	return r.applyQuarantine(ctx, incident, node, q, "")
}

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
