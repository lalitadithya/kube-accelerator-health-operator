package requests

// NVSentinel: fault-remediation/pkg/crstatus/checker.go

import (
	"context"
	"fmt"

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
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateNotFound
const (
	// CRStateNotFound is the state of a request that does not exist, or that is not the request of the remediation.
	CRStateNotFound CRState = "NotFound"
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

// Client creates the RemediationRequests and reads them.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker
type Client struct {
	// client is the client of the manager, which reads from the cache.
	client client.Client
	// reader reads the API server.
	reader client.Reader
	// scheme gives the kind of the Incident for the owner reference of a request.
	scheme *runtime.Scheme
}

// NewClient returns a Client that reads and writes with c, and reads the API server with reader.
func NewClient(c client.Client, reader client.Reader, scheme *runtime.Scheme) *Client {
	return &Client{client: c, reader: reader, scheme: scheme}
}

// GetCRState returns the state of the request crName of action on target, and the condition that gives the state.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (c *Client) GetCRState(ctx context.Context, incident *v1alpha1.Incident, crName string,
	target v1alpha1.EntitySelector, action string) (CRState, *metav1.Condition, error) {
	request, err := c.Get(ctx, crName)
	if err != nil {
		return "", nil, err
	}

	if request == nil || !metav1.IsControlledBy(request, incident) || request.Spec.ImpactSelector != target ||
		request.Spec.RecoveryAction != action {
		klog.FromContext(ctx).V(2).Info("CR not found", "crName", crName, "exists", request != nil)

		return CRStateNotFound, nil, nil
	}

	state, condition := checkCondition(request)

	return state, condition, nil
}

// Get returns the RemediationRequest named name from the cache, else from the API server, or nil when there is none.
func (c *Client) Get(ctx context.Context, name string) (*v1alpha1.RemediationRequest, error) {
	request := &v1alpha1.RemediationRequest{}

	found, err := kubeclient.GetCachedOrLive(ctx, c.client, c.reader, client.ObjectKey{Name: name}, request)
	if !found {
		return nil, err
	}

	return request, nil
}

// checkCondition reads the state of a request from its conditions Succeeded and Accepted.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
func checkCondition(request *v1alpha1.RemediationRequest) (CRState, *metav1.Condition) {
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
	logger := klog.FromContext(ctx)

	logger.V(2).Info("Creating RemediationRequest", "node", incident.Name, "request", name, "action", action)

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

	created, err := kubeclient.ApplyControlled(ctx, c.client, c.reader, incident, request, fieldManager)
	if err != nil {
		return nil, err
	}

	if !created {
		if request.Spec.ImpactSelector != target || request.Spec.RecoveryAction != action {
			return nil, fmt.Errorf("%w: RemediationRequest %s of Incident %s is for %s on %s %s, not for %s on %s %s",
				kubeclient.ErrOwnerMismatch, name, incident.Name, request.Spec.RecoveryAction,
				request.Spec.ImpactSelector.Kind, request.Spec.ImpactSelector.Match, action, target.Kind, target.Match)
		}

		logger.V(2).Info("RemediationRequest already exists for node, treating as success", "request", name,
			"node", incident.Name)

		return request, nil
	}

	logger.V(2).Info("Created RemediationRequest successfully", "request", name, "node", incident.Name,
		"action", action)

	return request, nil
}
