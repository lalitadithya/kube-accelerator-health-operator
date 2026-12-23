package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// stateManager is the field manager of the state label of the Nodes.
const stateManager = "node-state"

// laterStages are the conditions of the stages after the quarantine, the latest stage first.
var laterStages = []string{v1alpha1.ConditionRemediated, v1alpha1.ConditionLogCollected, v1alpha1.ConditionDrained}

// stageStates are the states of the reasons that each stage of laterStages writes.
var stageStates = map[string]map[string]v1alpha1.NodeState{
	v1alpha1.ConditionRemediated: {
		v1alpha1.ReasonInProgress: v1alpha1.NodeStateRemediating,
		v1alpha1.ReasonSucceeded:  v1alpha1.NodeStateRemediationSucceeded,
		v1alpha1.ReasonFailed:     v1alpha1.NodeStateRemediationFailed,
	},
	v1alpha1.ConditionLogCollected: {
		v1alpha1.ReasonInProgress: v1alpha1.NodeStateLogCollecting,
		v1alpha1.ReasonSucceeded:  v1alpha1.NodeStateLogCollectionSucceeded,
	},
	v1alpha1.ConditionDrained: {
		v1alpha1.ReasonInProgress: v1alpha1.NodeStateDraining,
		v1alpha1.ReasonSucceeded:  v1alpha1.NodeStateDrainSucceeded,
		v1alpha1.ReasonFailed:     v1alpha1.NodeStateDrainFailed,
		v1alpha1.ReasonStopped:    v1alpha1.NodeStateQuarantined,
	},
}

// nodeState returns the state of the stage conditions at the generation of Quarantined, or "" for no label.
func nodeState(incident *v1alpha1.Incident) (v1alpha1.NodeState, error) {
	conditions := incident.Status.Conditions

	quarantined := meta.FindStatusCondition(conditions, v1alpha1.ConditionQuarantined)
	if quarantined == nil || quarantined.Status != metav1.ConditionTrue {
		return "", nil
	}

	for _, conditionType := range laterStages {
		condition := meta.FindStatusCondition(conditions, conditionType)
		if condition == nil || condition.ObservedGeneration != quarantined.ObservedGeneration {
			continue
		}

		state, ok := stageStates[conditionType][condition.Reason]
		if !ok {
			return "", fmt.Errorf("the condition %s of node %s has the reason %s, which has no state", conditionType,
				v1alpha1.NodeName(&incident.Spec), condition.Reason)
		}

		return state, nil
	}

	return v1alpha1.NodeStateQuarantined, nil
}

// syncState is case 6: it applies the state of the stage conditions to the label of node, or removes the label.
func (r *Reconciler) syncState(ctx context.Context, incident *v1alpha1.Incident,
	node *corev1.Node) (reconcile.Result, error) {
	idle := reconcile.Result{RequeueAfter: r.ttlWait(incident)}

	state, err := nodeState(incident)
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to find the state of the node: %w", err)
	}

	if node.Labels[v1alpha1.NodeStateLabel] == string(state) {
		return idle, nil
	}

	if err := r.applyState(ctx, node, state); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the state: %w", err)
	}

	if state == "" {
		return reconcile.Result{RequeueAfter: removalCheckDelay}, nil
	}

	return reconcile.Result{}, nil
}

// applyState applies the state label to the Node with its UID as stateManager, or removes the label for no state.
// NVSentinel: commons/pkg/statemanager/statemanager.go: stateManager.UpdateNVSentinelStateNodeLabel
func (r *Reconciler) applyState(ctx context.Context, node *corev1.Node, state v1alpha1.NodeState) error {
	apply := corev1ac.Node(node.Name).WithUID(node.UID)
	if state != "" {
		apply.WithLabels(map[string]string{v1alpha1.NodeStateLabel: string(state)})
	}

	err := r.client.Apply(ctx, apply, client.FieldOwner(stateManager), client.ForceOwnership)
	if apierrors.IsConflict(err) {
		klog.FromContext(ctx).V(2).Info("Did not apply the state: the Node with the UID is gone", "node", node.Name)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to apply the state label to the Node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Applied the state label", "node", node.Name, "state", state)

	return nil
}
