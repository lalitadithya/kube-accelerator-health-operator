package controller

// This file applies a quarantine that holds again when the Node lacks a part of it: step 1 of a pass. The status of the
// Incident is the source of truth, and the stage keeps the Node in line with it, as a level-triggered controller does.
// Step 1 of fault-quarantine cancels the quarantine instead (cancelSession in nodestore_loop.go).

import (
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
)

// partsToRepair returns the parts of the recorded quarantine of the Incident that node lacks, while the quarantine
// holds (see missingParts). It returns nothing for a quarantine that this pass releases: the release changes the Node
// itself, and the pass can read the Incident from before the record of the release. It also returns nothing for a
// deleted Incident with no finalizer, because the API server refuses a new finalizer on it.
func partsToRepair(incident *v1alpha1.Incident, node *v1.Node) []string {
	q := incident.Status.Quarantine
	if q == nil || !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return nil
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		if step, _ := decideRelease(incident); step == releaseNow {
			return nil
		}
	}

	if incident.DeletionTimestamp != nil && !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return nil
	}

	return missingParts(node, q)
}

// repairQuarantine applies the recorded quarantine of the Incident again to node. `missing` names the parts that node
// lacks, for the log. The record does not change, so the step writes no status. It returns the Node as the repair
// wrote it, for the rest of the pass, or a nil Node when the pass ends.
//
// The circuit breakers do not stop a repair, and a repair is not a cordon event of their window. The breakers stop the
// steps that change a quarantine: the start, the growth, the release and the resume. A repair restores a quarantine
// that holds.
func (r *Reconciler) repairQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	missing []string) (*v1.Node, bool, error) {
	// The finalizer comes before the change of the Node, as for a new quarantine. The next pass repairs.
	if !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return nil, false, r.addFinalizer(ctx, incident)
	}

	q := incident.Status.Quarantine

	err := r.nodes.UpdateNode(WithNodeUID(ctx, node.UID), node.Name, func(n *v1.Node) error {
		return nodequarantine.Apply(ctx, n, q)
	})
	if err != nil {
		return nil, false, fmt.Errorf("failed to apply the quarantine again to node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name,
		"parts", missing)

	// The Node client reads its own writes, also when the cache does not have them yet.
	return r.nodeForPass(ctx, node.Name)
}

// missingParts returns the parts of the quarantine q that node lacks: the cordon of a quarantine that cordons the
// node, each taint with its key, effect and value, and each label with its value. The repair applies the record as it
// is, also the cordon and the taints that the node had before the quarantine.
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
