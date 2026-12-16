// Package requests creates the RemediationRequests of the remediation stage, and reads their state. It is the
// maintenance CR code of the fault-remediation of NVSentinel (the remediation and crstatus packages), for the one kind
// of request that the core fills from the Incident in place of a template.
package requests

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// firstAttempt is the suffix of the name of the RemediationRequest of the first step of a recovery ladder, the first
// attempt, as in the design document. The stage runs only the first step yet.
const firstAttempt = "a1"

// CRState is the state of a RemediationRequest. It is the CRState of the crstatus package of fault-remediation, with
// CRStateRefused for a request that its plugin refused.
type CRState string

const (
	CRStateNotFound   CRState = "NotFound"
	CRStateInProgress CRState = "InProgress"
	CRStateSucceeded  CRState = "Succeeded"
	CRStateFailed     CRState = "Failed"
	CRStateRefused    CRState = "Refused"
)

// ErrRequestOwnerMismatch reports that a RemediationRequest of another Incident, or of nobody, holds the name of the
// request of an Incident, which comes from the name of the Incident only: for example the request of an earlier
// Incident of the node, which the garbage collector has not deleted yet. Callers keep that request and leave the
// remediation Pending.
var ErrRequestOwnerMismatch = errors.New("existing RemediationRequest belongs to another Incident")

// ErrRequestUnverified reports that a RemediationRequest with the name exists, or existed, but could not be read to
// check its owner. Callers handle it like ErrRequestOwnerMismatch.
var ErrRequestUnverified = errors.New("existing RemediationRequest could not be verified")

// IsRequestCollision reports whether another RemediationRequest holds, or may hold, the name. Nothing was created
// and nothing failed, so the remediation is retried.
func IsRequestCollision(err error) bool {
	return errors.Is(err, ErrRequestOwnerMismatch) || errors.Is(err, ErrRequestUnverified)
}

// maxRequestCreates bounds the create calls of one attempt. The RemediationRequest that holds the name can be deleted
// between the create that reports AlreadyExists and the read that verifies it, so the create runs once more.
const maxRequestCreates = 2

// Client creates the RemediationRequests and reads them.
type Client struct {
	client client.Client // the client of the manager, which reads the RemediationRequests from the cache
	reader client.Reader // reads the API server
	scheme *runtime.Scheme
}

// NewClient returns a Client that writes and reads the RemediationRequests with c, which reads the cache of the
// manager, and reads the API server with reader where the cache can lag.
func NewClient(c client.Client, reader client.Reader, scheme *runtime.Scheme) *Client {
	return &Client{client: c, reader: reader, scheme: scheme}
}

// Name returns the name of the RemediationRequest of the first step of the recovery ladder of the Incident named
// incident. The name of a request comes from the Incident only, so each pass finds the request that an earlier pass
// created, as a Kubernetes-mode record of fault-remediation finds its maintenance CR by the name of the record. A name
// of more than 253 characters gets a hash of the full name in place of its end (see boundName).
func Name(incident string) string {
	return boundName(incident+"-"+firstAttempt, validation.DNS1123SubdomainMaxLength)
}

// boundName returns name when it has at most limit characters. Else it truncates name and adds a hash of the full name,
// so the result stays unique, deterministic and ends in an alphanumeric character.
func boundName(name string, limit int) string {
	if len(name) <= limit {
		return name
	}

	sum := sha256.Sum256([]byte(name))
	suffix := hex.EncodeToString(sum[:])[:8]
	prefix := strings.TrimRight(name[:limit-len(suffix)-1], "-_.")

	return prefix + "-" + suffix
}

// GetCRState returns the state of the RemediationRequest named crName, with the condition that decides it. A request
// that does not exist is CRStateNotFound. Any other read error is returned, because it says nothing about the request:
// treating it as missing would fail a remediation that runs, and treating it as in progress would hide the error.
func (c *Client) GetCRState(ctx context.Context, crName string) (CRState, *metav1.Condition, error) {
	request, err := c.Get(ctx, crName)
	if err != nil {
		return "", nil, err
	}

	if request == nil {
		klog.FromContext(ctx).V(2).Info("CR not found", "crName", crName)

		return CRStateNotFound, nil, nil
	}

	state, condition := checkCondition(request)

	return state, condition, nil
}

// Get returns the RemediationRequest named name, or nil when there is none. It reads the cache, and confirms a missing
// request with the API server, because the cache can lag a request that the last pass created.
func (c *Client) Get(ctx context.Context, name string) (*v1alpha1.RemediationRequest, error) {
	request := &v1alpha1.RemediationRequest{}

	err := c.client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		err = c.reader.Get(ctx, client.ObjectKey{Name: name}, request)
	}

	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to get RemediationRequest %s: %w", name, err)
	}

	return request, nil
}

// checkCondition reads the state of a request from its conditions, as checkCondition of crstatus does with the
// complete condition type of an action, which is Succeeded for every RemediationRequest: True gives CRStateSucceeded,
// False gives CRStateFailed, and else the request is in progress, unless its plugin set Accepted to False.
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
func findConditionStatus(conditions []metav1.Condition, completeConditionType string) (string, *metav1.Condition) {
	for i := range conditions {
		condition := &conditions[i]
		if condition.Type == completeConditionType {
			return string(condition.Status), condition
		}
	}

	return "", nil
}

// Create creates the RemediationRequest named name for target, the node of incident or a device of the node, with the
// recovery action and the parameters of the rule set (createMaintenanceCR of fault-remediation). The Incident controls
// the request, so the request goes with the Incident, and its changes queue the Incident. An existing request with
// the name that the Incident controls counts as created, as an existing maintenance CR does: a pass after a crash
// finds it. The returned request has the creation time of the request that exists.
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

	// The reference does not block the deletion of the Incident, so the controller needs no write of its finalizers.
	if err := controllerutil.SetControllerReference(incident, request, c.scheme,
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of RemediationRequest %s: %w", name, err)
	}

	created, err := c.createOrReuseRequest(ctx, request, incident)
	if err != nil {
		return nil, err
	}

	if !created {
		logger.V(2).Info("RemediationRequest already exists for node, treating as success", "request", name,
			"node", incident.Name)

		return request, nil
	}

	logger.V(2).Info("Created RemediationRequest successfully", "request", name, "node", incident.Name,
		"action", action)

	return request, nil
}

// createOrReuseRequest creates the RemediationRequest, or reuses an existing one with the same name that the Incident
// controls (createOrReuseMaintenanceCR of fault-remediation). It reports whether it created the request. A reused
// request is copied into request.
func (c *Client) createOrReuseRequest(ctx context.Context, request *v1alpha1.RemediationRequest,
	incident *v1alpha1.Incident) (bool, error) {
	for range maxRequestCreates {
		err := c.client.Create(ctx, request)
		if err == nil {
			return true, nil
		}

		if !apierrors.IsAlreadyExists(err) {
			return false, fmt.Errorf("failed to create RemediationRequest: %w", err)
		}

		existing := &v1alpha1.RemediationRequest{}

		err = c.reader.Get(ctx, client.ObjectKeyFromObject(request), existing)
		if apierrors.IsNotFound(err) {
			klog.FromContext(ctx).V(2).Info("RemediationRequest was deleted after the create found it, "+
				"creating it again", "request", request.Name)

			continue
		}

		if err != nil {
			return false, fmt.Errorf("%w: reading RemediationRequest %s: %w", ErrRequestUnverified, request.Name, err)
		}

		if err := checkExistingRequest(ctx, existing, incident); err != nil {
			return false, err
		}

		existing.DeepCopyInto(request)

		return false, nil
	}

	return false, fmt.Errorf("%w: RemediationRequest %s was deleted again before it could be read",
		ErrRequestUnverified, request.Name)
}

// checkExistingRequest accepts an existing RemediationRequest with the name only when the Incident controls it
// (checkExistingMaintenanceCR of fault-remediation). Otherwise it keeps the request and returns
// ErrRequestOwnerMismatch.
func checkExistingRequest(ctx context.Context, existing *v1alpha1.RemediationRequest,
	incident *v1alpha1.Incident) error {
	if !Owned(existing, incident) {
		klog.FromContext(ctx).Info("RemediationRequest already exists for another Incident; "+
			"keeping it and leaving the remediation Pending", "request", existing.Name, "node", incident.Name)

		return fmt.Errorf("%w: RemediationRequest %s is not controlled by Incident %s", ErrRequestOwnerMismatch,
			existing.Name, incident.Name)
	}

	return nil
}

// Delete deletes the RemediationRequest named name when incident controls it, as the garbage collector deletes the
// maintenance CR of a deleted Node in NVSentinel: a plugin must not act on a new Node with the name of the node.
// deleted reports whether the call deleted a request, and gone whether no request of incident has the name after the
// call. A request that another object controls is left as it is.
func (c *Client) Delete(ctx context.Context, incident *v1alpha1.Incident, name string) (deleted, gone bool,
	err error) {
	request, err := c.Get(ctx, name)
	if err != nil {
		return false, false, err
	}

	if request == nil || request.DeletionTimestamp != nil {
		return false, true, nil
	}

	if !Owned(request, incident) {
		return false, false, nil
	}

	err = c.client.Delete(ctx, request, client.Preconditions{UID: &request.UID})
	if apierrors.IsNotFound(err) {
		return false, true, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("failed to delete RemediationRequest %s: %w", name, err)
	}

	return true, true, nil
}

// Owned reports whether incident controls request.
func Owned(request *v1alpha1.RemediationRequest, incident *v1alpha1.Incident) bool {
	ref := metav1.GetControllerOfNoCopy(request)

	return ref != nil && ref.UID == incident.UID
}
