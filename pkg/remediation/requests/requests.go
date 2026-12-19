// Package requests creates the RemediationRequests of the remediation stage, and reads their state. It ports the
// remediation and crstatus packages of fault-remediation, for one kind of request that the core fills from the
// Incident, with no template.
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

// CRState is the state of a RemediationRequest. It adds CRStateRefused for a request that its plugin refused.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRState
type CRState string

// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateNotFound
const (
	CRStateNotFound   CRState = "NotFound"
	CRStateInProgress CRState = "InProgress"
	CRStateSucceeded  CRState = "Succeeded"
	CRStateFailed     CRState = "Failed"
	CRStateRefused    CRState = "Refused"
)

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// Client creates the RemediationRequests and reads them.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker
type Client struct {
	client client.Client // the client of the manager, which reads from the cache
	reader client.Reader // reads the API server
	scheme *runtime.Scheme
}

// NewClient returns a Client that reads and writes with c, the client of the manager. It reads the API server with
// reader where the cache can lag.
func NewClient(c client.Client, reader client.Reader, scheme *runtime.Scheme) *Client {
	return &Client{client: c, reader: reader, scheme: scheme}
}

// GetCRState returns the state of the RemediationRequest named crName of action on target for incident, with the
// condition that decides it. A request that does not exist is CRStateNotFound: the remediation stage creates it while a
// failure is open. A request with the name can be the request of another Incident, or of another target or action.
// It is not the request of the remediation, so it is CRStateNotFound too. The stage then tries to create the request,
// and fails until the name is free (see Create).
//
// A read error that is not NotFound says nothing about the request, so GetCRState returns it. NotFound for such an
// error creates a second request for a remediation that runs, and InProgress hides the error.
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

// Get returns the RemediationRequest named name, or nil when there is none. It reads the cache, then the API server
// when the cache does not have the request. The cache can lag a request that the last pass created.
func (c *Client) Get(ctx context.Context, name string) (*v1alpha1.RemediationRequest, error) {
	request := &v1alpha1.RemediationRequest{}

	found, err := kubeclient.GetCachedOrLive(ctx, c.client, c.reader, client.ObjectKey{Name: name}, request)
	if !found {
		return nil, err
	}

	return request, nil
}

// checkCondition reads the state of a request from its condition Succeeded: True gives CRStateSucceeded, and False
// gives CRStateFailed. Else the request is in progress, unless its plugin set Accepted to False.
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

// findConditionStatus returns the status of the condition of type completeConditionType, with the condition, or ""
// when the request has no such condition.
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

// Create creates the RemediationRequest named name of action on target, with the parameters of the rule, with a
// server-side apply. The Incident controls the request: the request goes with the Incident, and a change of the request
// queues the Incident. A request with the name that the Incident controls counts as created, with its creation time,
// when it has the target and the action. When another object holds the name, or a request of the Incident has another
// target or action, Create returns an error that [kubeclient.IsCollision] reports: the request of another action is not
// the request of the decision.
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

	// The reference does not block the deletion of the Incident, so the controller needs no permission to update the
	// finalizers of the Incident.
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
