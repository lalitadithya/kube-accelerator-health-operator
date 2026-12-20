package remediationrequests

// NVSentinel: fault-remediation/pkg/crstatus/checker.go

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// CRState is the state of a RemediationRequest, with CRStateRefused for a request that its plugin refused.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRState
type CRState string

// The states of a RemediationRequest.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateInProgress
const (
	// CRStateInProgress is the state of a request that did not end.
	CRStateInProgress CRState = "InProgress"
	// CRStateSucceeded is the state of a request whose condition Succeeded is True.
	CRStateSucceeded CRState = "Succeeded"
	// CRStateFailed is the state of a request whose condition Succeeded is False.
	CRStateFailed CRState = "Failed"
	// CRStateRefused is the state of a request whose plugin set the condition Accepted to False.
	CRStateRefused CRState = "Refused"
)

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// Client creates the RemediationRequests and reads them from the cache.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker
type Client struct {
	// client is the client of the manager, which reads from the cache.
	client client.Client
	// scheme gives the kind of the Incident for the owner reference of a request.
	scheme *runtime.Scheme
}

// NewClient returns a Client that reads the cache and writes with c.
func NewClient(c client.Client, scheme *runtime.Scheme) *Client {
	return &Client{client: c, scheme: scheme}
}

// Get returns the RemediationRequest named name that incident controls, from the cache, or nil when there is none.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkExistingMaintenanceCR
func (c *Client) Get(ctx context.Context, incident *v1alpha1.Incident, name string) (*v1alpha1.RemediationRequest,
	error) {
	request := &v1alpha1.RemediationRequest{}

	err := c.client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the RemediationRequest %s from the cache: %w", name, err)
	}

	if !metav1.IsControlledBy(request, incident) {
		return nil, fmt.Errorf("%w: RemediationRequest %s is not controlled by Incident %s",
			kubeclient.ErrOwnerMismatch, name, incident.Name)
	}

	return request, nil
}

// State reads the state of request from its conditions Succeeded and Accepted, with the condition that gives it.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
func State(request *v1alpha1.RemediationRequest) (CRState, *metav1.Condition) {
	conditionStatus, condition := findConditionStatus(request.Status.Conditions, v1alpha1.ConditionSucceeded)

	switch conditionStatus {
	case "True":
		return CRStateSucceeded, condition
	case "False":
		return CRStateFailed, condition
	}

	if accepted, condition := findConditionStatus(request.Status.Conditions, v1alpha1.ConditionAccepted); accepted ==
		"False" {
		return CRStateRefused, condition
	}

	return CRStateInProgress, nil
}

// findConditionStatus returns the status and the condition of type completeConditionType, or "" when there is none.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.findConditionStatus
func findConditionStatus(conditions []metav1.Condition, completeConditionType string) (string, *metav1.Condition) {
	for i := range conditions {
		condition := &conditions[i]
		if condition.Type == completeConditionType {
			return string(condition.Status), condition
		}
	}

	return "", nil
}

// Create applies the RemediationRequest named name of action on target with parameters, which incident controls.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createMaintenanceCR
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.createOrReuseMaintenanceCR
func (c *Client) Create(ctx context.Context, incident *v1alpha1.Incident, name string, target v1alpha1.EntitySelector,
	action string, parameters map[string]string) (*v1alpha1.RemediationRequest, error) {
	request := &v1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.RemediationRequestSpec{
			ImpactSelector: target,
			RecoveryAction: action,
			Parameters:     parameters,
		},
	}

	if err := controllerutil.SetControllerReference(incident, request, c.scheme,
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of RemediationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, c.client, c.client, incident, request, fieldManager)
	if err != nil {
		return nil, err
	}

	if !created && (request.Spec.ImpactSelector != target || request.Spec.RecoveryAction != action) {
		return nil, fmt.Errorf("%w: RemediationRequest %s of Incident %s is for %s on %s %s, not for %s on %s %s",
			kubeclient.ErrOwnerMismatch, name, incident.Name, request.Spec.RecoveryAction,
			request.Spec.ImpactSelector.Kind, request.Spec.ImpactSelector.Match, action, target.Kind, target.Match)
	}

	klog.FromContext(ctx).V(2).Info("Applied the RemediationRequest", "node", incident.Name, "request", name,
		"action", action, "created", created)

	return request, nil
}
