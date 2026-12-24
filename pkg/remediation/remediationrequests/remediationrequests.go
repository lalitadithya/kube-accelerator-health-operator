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
)

// State is the state of a RemediationRequest, with StateRefused for a request that its plugin refused.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRState
type State string

// The states of a RemediationRequest.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateInProgress
const (
	// StateInProgress is the state of a request that did not end.
	StateInProgress State = "InProgress"
	// StateSucceeded is the state of a request whose condition Succeeded is True.
	StateSucceeded State = "Succeeded"
	// StateFailed is the state of a request whose condition Succeeded is False.
	StateFailed State = "Failed"
	// StateRefused is the state of a request whose plugin set the condition Accepted to False.
	StateRefused State = "Refused"
)

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// Client creates the RemediationRequests of the remediation stage.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient
type Client struct {
	// client is the client of the manager, which reads from the cache.
	client client.Client
}

// NewClient returns a Client that reads the cache and writes with kubeClient.
func NewClient(kubeClient client.Client) *Client {
	return &Client{client: kubeClient}
}

// StateOf reads the state of request from its conditions Succeeded and Accepted, with the condition that gives it.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.findConditionStatus
func StateOf(remediationRequest *incidentv1alpha1.RemediationRequest) (State, *metav1.Condition) {
	succeeded := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionSucceeded)
	if succeeded != nil && succeeded.Status == metav1.ConditionTrue {
		return StateSucceeded, succeeded
	}

	if succeeded != nil && succeeded.Status == metav1.ConditionFalse {
		return StateFailed, succeeded
	}

	accepted := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionAccepted)
	if accepted != nil && accepted.Status == metav1.ConditionFalse {
		return StateRefused, accepted
	}

	return StateInProgress, nil
}

// Create applies the RemediationRequest of action on target with parameters, which incident controls.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createMaintenanceCR
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createOrReuseMaintenanceCR
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: checkExistingMaintenanceCR
func (c *Client) Create(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	target incidentv1alpha1.EntitySelector,
	action string,
	parameters map[string]string,
) (*incidentv1alpha1.RemediationRequest, error) {
	logger := klog.FromContext(ctx)

	name := RequestName(incidentv1alpha1.NodeName(&incident.Spec), target, action)
	remediationRequest := &incidentv1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.RemediationRequestSpec{
			ImpactSelector: target,
			RecoveryAction: action,
			Parameters:     parameters,
		},
	}

	err := controllerutil.SetControllerReference(
		incident,
		remediationRequest,
		c.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of RemediationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, c.client, c.client, incident, remediationRequest, fieldManager)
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
		"node", incidentv1alpha1.NodeName(&incident.Spec),
		"remediationRequest", name,
		"action", action,
		"created", created)

	return remediationRequest, nil
}
