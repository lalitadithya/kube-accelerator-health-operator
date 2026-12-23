package framework

import (
	"context"
	"fmt"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

// RemediationRequestName returns the name of the RemediationRequest of action on entity of node.
func RemediationRequestName(node string, entity v1alpha1.EntitySelector, action string) string {
	return remediationrequests.RequestName(node, entity, action)
}

// WaitForRemediationRequest waits until the RemediationRequest exists, and returns it.
func (f *Framework) WaitForRemediationRequest(ctx context.Context, name string) *v1alpha1.RemediationRequest {
	ginkgo.GinkgoHelper()

	request := &v1alpha1.RemediationRequest{}

	gomega.Eventually(ctx, func() error {
		return f.Client.Get(ctx, types.NamespacedName{Name: name}, request)
	}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.Succeed(), "no RemediationRequest %s", name)

	return request
}

// CompleteRemediationRequest sets the conditions Accepted and Succeeded of the request, as a remediation plugin does.
func (f *Framework) CompleteRemediationRequest(ctx context.Context, name string, succeeded bool, message string) error {
	result := metav1.ConditionTrue
	if !succeeded {
		result = metav1.ConditionFalse
	}

	err := f.SetRemediationRequestConditions(ctx, name,
		metav1.Condition{Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
			Message: "The e2e test accepted the request"},
		metav1.Condition{Type: v1alpha1.ConditionSucceeded, Status: result, Reason: "Done", Message: message})
	if err != nil {
		return fmt.Errorf("failed to complete the RemediationRequest %s: %w", name, err)
	}

	return nil
}

// SetRemediationRequestConditions sets the conditions in the status of the RemediationRequest, as a plugin does.
func (f *Framework) SetRemediationRequestConditions(ctx context.Context, name string,
	conditions ...metav1.Condition,
) error {
	request := &v1alpha1.RemediationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, request); err != nil {
		return fmt.Errorf("failed to read the RemediationRequest %s: %w", name, err)
	}

	base := request.DeepCopy()

	for _, condition := range conditions {
		condition.LastTransitionTime = metav1.NewTime(time.Now())
		meta.SetStatusCondition(&request.Status.Conditions, condition)
	}

	if err := f.Client.Status().Patch(ctx, request, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to set the conditions of the RemediationRequest %s: %w", name, err)
	}

	return nil
}

// RemediationRequestsOfIncident returns the RemediationRequests that the Incident of the node controls.
func (f *Framework) RemediationRequestsOfIncident(ctx context.Context, node string) ([]v1alpha1.RemediationRequest,
	error,
) {
	list := &v1alpha1.RemediationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the RemediationRequests: %w", err)
	}

	var found []v1alpha1.RemediationRequest

	for _, request := range list.Items {
		if owner := metav1.GetControllerOf(&request); owner != nil && owner.Kind == "Incident" && owner.Name == node {
			found = append(found, request)
		}
	}

	return found, nil
}

// DrainRequestsOfIncident returns the DrainRequests that the Incident of the node controls.
// NVSentinel: tests/helpers/custom_drain.go: listDrainRequests
func (f *Framework) DrainRequestsOfIncident(ctx context.Context, node string) ([]v1alpha1.DrainRequest, error) {
	list := &v1alpha1.DrainRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the DrainRequests: %w", err)
	}

	var found []v1alpha1.DrainRequest

	for _, request := range list.Items {
		if owner := metav1.GetControllerOf(&request); owner != nil && owner.Kind == "Incident" && owner.Name == node {
			found = append(found, request)
		}
	}

	return found, nil
}

// WaitForDrainRequest waits until the Incident of the node controls one DrainRequest, and returns it.
// NVSentinel: tests/helpers/custom_drain.go: WaitForDrainRequest
func (f *Framework) WaitForDrainRequest(ctx context.Context, node string) *v1alpha1.DrainRequest {
	ginkgo.GinkgoHelper()

	var request *v1alpha1.DrainRequest

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		requests, err := f.DrainRequestsOfIncident(ctx, node)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(requests).To(gomega.HaveLen(1))

		request = &requests[0]
	}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.Succeed(), "no DrainRequest of the Incident %s", node)

	return request
}

// CompleteDrainRequest sets the condition DrainComplete of the DrainRequest to True, as a drain plugin does.
// NVSentinel: tests/helpers/custom_drain.go: CompleteDrainRequest
func (f *Framework) CompleteDrainRequest(ctx context.Context, request *v1alpha1.DrainRequest) error {
	current := &v1alpha1.DrainRequest{}
	if err := f.Client.Get(ctx, client.ObjectKeyFromObject(request), current); err != nil {
		return fmt.Errorf("failed to read the DrainRequest %s: %w", request.Name, err)
	}

	base := current.DeepCopy()

	meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionDrainComplete,
		Status: metav1.ConditionTrue, Reason: "DrainComplete", Message: "The e2e test moved the pods of the plugin",
		LastTransitionTime: metav1.NewTime(time.Now())})

	if err := f.Client.Status().Patch(ctx, current, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to complete the DrainRequest %s: %w", request.Name, err)
	}

	return nil
}

// ValidationRequestsOfNode returns the ValidationRequests that target the node.
func (f *Framework) ValidationRequestsOfNode(ctx context.Context, node string) ([]v1alpha1.ValidationRequest, error) {
	list := &v1alpha1.ValidationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the ValidationRequests: %w", err)
	}

	var found []v1alpha1.ValidationRequest

	for _, request := range list.Items {
		for _, target := range request.TargetNodeNames() {
			if target == node {
				found = append(found, request)
				break
			}
		}
	}

	return found, nil
}
