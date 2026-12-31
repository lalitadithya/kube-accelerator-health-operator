package remediationrequests

// NVSentinel: fault-remediation/pkg/crstatus/checker.go

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// StateOf reads the state of request from its conditions Succeeded and Accepted, with the condition that gives it.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.findCondition
func StateOf(remediationRequest *incidentv1alpha1.RemediationRequest) (sharedtypes.RequestState, *metav1.Condition) {
	succeeded := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionSucceeded)
	if succeeded != nil && succeeded.Status == metav1.ConditionTrue {
		return sharedtypes.RequestStateSucceeded, succeeded
	}

	if succeeded != nil && succeeded.Status == metav1.ConditionFalse {
		return sharedtypes.RequestStateFailed, succeeded
	}

	accepted := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionAccepted)
	if accepted != nil && accepted.Status == metav1.ConditionFalse {
		return StateRefused, accepted
	}

	return sharedtypes.RequestStateInProgress, nil
}

// Create applies the RemediationRequest name of action on target with parameters and the reference to incident.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createMaintenanceCR
func Create(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	name string,
	target incidentv1alpha1.EntitySelector,
	action string,
	parameters map[string]string,
) (*incidentv1alpha1.RemediationRequest, error) {
	logger := klog.FromContext(ctx)

	incidentRef, err := kubeclient.TypedReference(incident, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to refer to the Incident of RemediationRequest %s: %w", name, err)
	}

	remediationRequest := &incidentv1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.RemediationRequestSpec{
			IncidentRef:    incidentRef,
			ImpactSelector: target,
			RecoveryAction: action,
			Parameters:     parameters,
		},
	}

	err = controllerutil.SetControllerReference(
		incident,
		remediationRequest,
		kubeClient.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of RemediationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(
		ctx,
		kubeClient,
		kubeClient,
		incident,
		remediationRequest,
		sharedtypes.RemediationController,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the RemediationRequest %s: %w", name, err)
	}

	sameWork := remediationRequest.Spec.ImpactSelector == target && remediationRequest.Spec.RecoveryAction == action
	if !created && !sameWork {
		return nil, fmt.Errorf(
			"%w: RemediationRequest %s of Incident %s is for %s on %s %s, not for %s on %s %s",
			kubeclient.ErrOwnerMismatch,
			name,
			incident.Name,
			remediationRequest.Spec.RecoveryAction,
			remediationRequest.Spec.ImpactSelector.Kind,
			remediationRequest.Spec.ImpactSelector.Match,
			action,
			target.Kind,
			target.Match,
		)
	}

	logger.V(2).Info("Applied the RemediationRequest",
		"node", incident.Spec.NodeMeta.Name,
		"remediationRequest", name,
		"action", action,
		"created", created)

	return remediationRequest, nil
}
