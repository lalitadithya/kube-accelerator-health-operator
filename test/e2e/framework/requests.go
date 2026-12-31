package framework

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

// IncidentRef returns the reference of a request to the Incident name, in the API group that serves the Incidents.
func (f *Framework) IncidentRef(name string) corev1.TypedObjectReference {
	group := incidentv1alpha1.GroupVersion.Group
	if f.IncidentsFromAPIServer {
		group = incidentv1alpha1.APIGroupName
	}

	return corev1.TypedObjectReference{APIGroup: &group, Kind: incidentv1alpha1.IncidentKind, Name: name}
}

// RemediationRequestName returns the name of the RemediationRequest of action on entity of node, at revision 1.
func RemediationRequestName(nodeName string, entity incidentv1alpha1.EntitySelector, action string) string {
	return remediationrequests.RequestName(nodeName, entity, action, 1)
}

// WaitForRemediationRequest waits until the RemediationRequest exists, and returns it.
func (f *Framework) WaitForRemediationRequest(ctx context.Context, name string) *incidentv1alpha1.RemediationRequest {
	ginkgo.GinkgoHelper()

	remediationRequest := &incidentv1alpha1.RemediationRequest{}

	gomega.Eventually(ctx, func() error {
		return f.Client.Get(ctx, types.NamespacedName{Name: name}, remediationRequest)
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.Succeed(), "no RemediationRequest %s", name)

	return remediationRequest
}

// CompleteRemediationRequest sets the conditions Accepted and Succeeded of the request, as a remediation plugin does.
func (f *Framework) CompleteRemediationRequest(ctx context.Context, name string, succeeded bool, message string) error {
	succeededStatus := metav1.ConditionTrue
	if !succeeded {
		succeededStatus = metav1.ConditionFalse
	}

	acceptedCondition := metav1.Condition{
		Type:    incidentv1alpha1.ConditionAccepted,
		Status:  metav1.ConditionTrue,
		Reason:  "Accepted",
		Message: "The e2e test accepted the request",
	}
	succeededCondition := metav1.Condition{
		Type:    incidentv1alpha1.ConditionSucceeded,
		Status:  succeededStatus,
		Reason:  "Done",
		Message: message,
	}

	err := f.SetRemediationRequestConditions(ctx, name, acceptedCondition, succeededCondition)
	if err != nil {
		return fmt.Errorf("failed to complete the RemediationRequest %s: %w", name, err)
	}

	return nil
}

// SetRemediationRequestConditions sets the conditions in the status of the RemediationRequest, as a plugin does.
func (f *Framework) SetRemediationRequestConditions(
	ctx context.Context,
	name string,
	conditions ...metav1.Condition,
) error {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, remediationRequest); err != nil {
		return fmt.Errorf("failed to read the RemediationRequest %s: %w", name, err)
	}

	base := remediationRequest.DeepCopy()

	for _, condition := range conditions {
		condition.LastTransitionTime = metav1.NewTime(time.Now())
		meta.SetStatusCondition(&remediationRequest.Status.Conditions, condition)
	}

	if err := f.Client.Status().Patch(ctx, remediationRequest, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to set the conditions of the RemediationRequest %s: %w", name, err)
	}

	return nil
}

// RemediationRequestsOfIncident returns the RemediationRequests that the Incident of the node controls.
func (f *Framework) RemediationRequestsOfIncident(
	ctx context.Context,
	nodeName string,
) ([]incidentv1alpha1.RemediationRequest, error) {
	list := &incidentv1alpha1.RemediationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the RemediationRequests: %w", err)
	}

	var found []incidentv1alpha1.RemediationRequest

	for _, remediationRequest := range list.Items {
		owner := metav1.GetControllerOf(&remediationRequest)

		controlledByIncident := owner != nil && owner.Kind == incidentv1alpha1.IncidentKind && owner.Name == nodeName
		if controlledByIncident {
			found = append(found, remediationRequest)
		}
	}

	return found, nil
}

// DrainRequestsOfIncident returns the DrainRequests that the Incident of the node controls.
// NVSentinel: tests/helpers/custom_drain.go: listDrainRequests
func (f *Framework) DrainRequestsOfIncident(
	ctx context.Context,
	nodeName string,
) ([]incidentv1alpha1.DrainRequest, error) {
	list := &incidentv1alpha1.DrainRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the DrainRequests: %w", err)
	}

	var found []incidentv1alpha1.DrainRequest

	for _, drainRequest := range list.Items {
		owner := metav1.GetControllerOf(&drainRequest)

		controlledByIncident := owner != nil && owner.Kind == incidentv1alpha1.IncidentKind && owner.Name == nodeName
		if controlledByIncident {
			found = append(found, drainRequest)
		}
	}

	return found, nil
}

// WaitForDrainRequest waits until the Incident of the node controls one DrainRequest, and returns it.
// NVSentinel: tests/helpers/custom_drain.go: WaitForDrainRequest
func (f *Framework) WaitForDrainRequest(ctx context.Context, nodeName string) *incidentv1alpha1.DrainRequest {
	ginkgo.GinkgoHelper()

	var drainRequest *incidentv1alpha1.DrainRequest

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		drainRequests, err := f.DrainRequestsOfIncident(ctx, nodeName)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(drainRequests).To(gomega.HaveLen(1))

		drainRequest = &drainRequests[0]
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.Succeed(), "no DrainRequest of the Incident %s", nodeName)

	return drainRequest
}

// CompleteDrainRequest sets the condition DrainComplete of the DrainRequest to True, as a drain plugin does.
// NVSentinel: tests/helpers/custom_drain.go: CompleteDrainRequest
func (f *Framework) CompleteDrainRequest(ctx context.Context, drainRequest *incidentv1alpha1.DrainRequest) error {
	current := &incidentv1alpha1.DrainRequest{}
	if err := f.Client.Get(ctx, client.ObjectKeyFromObject(drainRequest), current); err != nil {
		return fmt.Errorf("failed to read the DrainRequest %s: %w", drainRequest.Name, err)
	}

	base := current.DeepCopy()

	meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
		Type:               incidentv1alpha1.ConditionDrainComplete,
		Status:             metav1.ConditionTrue,
		Reason:             "DrainComplete",
		Message:            "The e2e test moved the pods of the plugin",
		LastTransitionTime: metav1.NewTime(time.Now()),
	})

	if err := f.Client.Status().Patch(ctx, current, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to complete the DrainRequest %s: %w", drainRequest.Name, err)
	}

	return nil
}

// ValidationRequestsOfNode returns the ValidationRequests that target the node.
func (f *Framework) ValidationRequestsOfNode(
	ctx context.Context,
	nodeName string,
) ([]incidentv1alpha1.ValidationRequest, error) {
	list := &incidentv1alpha1.ValidationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the ValidationRequests: %w", err)
	}

	var found []incidentv1alpha1.ValidationRequest

	for _, validationRequest := range list.Items {
		if slices.Contains(validationRequest.TargetNodeNames(), nodeName) {
			found = append(found, validationRequest)
		}
	}

	return found, nil
}
