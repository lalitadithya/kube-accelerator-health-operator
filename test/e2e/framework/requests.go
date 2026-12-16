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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// RemediationRequestName returns the name of the RemediationRequest of the given attempt for the node, such as
// node-a1 for the first attempt.
func RemediationRequestName(node string, attempt int) string {
	return fmt.Sprintf("%s-a%d", node, attempt)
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

// CompleteRemediationRequest does the work of a remediation plugin, as the README does with kubectl patch: it sets
// the conditions Accepted and Succeeded of the RemediationRequest. The status of Succeeded is the result.
func (f *Framework) CompleteRemediationRequest(ctx context.Context, name string, succeeded bool, message string) error {
	result := metav1.ConditionTrue
	if !succeeded {
		result = metav1.ConditionFalse
	}

	return f.SetRemediationRequestConditions(ctx, name,
		metav1.Condition{Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
			Message: "The e2e test accepted the request"},
		metav1.Condition{Type: v1alpha1.ConditionSucceeded, Status: result, Reason: "Done", Message: message})
}

// SetRemediationRequestConditions sets the conditions in the status of the RemediationRequest, as a remediation
// plugin does.
func (f *Framework) SetRemediationRequestConditions(ctx context.Context, name string,
	conditions ...metav1.Condition,
) error {
	request := &v1alpha1.RemediationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, request); err != nil {
		return fmt.Errorf("read the RemediationRequest %s: %w", name, err)
	}

	base := request.DeepCopy()

	for _, condition := range conditions {
		condition.LastTransitionTime = metav1.NewTime(time.Now())
		meta.SetStatusCondition(&request.Status.Conditions, condition)
	}

	if err := f.Client.Status().Patch(ctx, request, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("set the conditions of the RemediationRequest %s: %w", name, err)
	}

	return nil
}

// RemediationRequestsOfIncident returns the RemediationRequests that the Incident of the node controls.
func (f *Framework) RemediationRequestsOfIncident(ctx context.Context, node string) ([]v1alpha1.RemediationRequest,
	error,
) {
	list := &v1alpha1.RemediationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list the RemediationRequests: %w", err)
	}

	var found []v1alpha1.RemediationRequest

	for _, request := range list.Items {
		if owner := metav1.GetControllerOf(&request); owner != nil && owner.Kind == "Incident" && owner.Name == node {
			found = append(found, request)
		}
	}

	return found, nil
}

// ValidationRequestsOfNode returns the ValidationRequests that target the node.
func (f *Framework) ValidationRequestsOfNode(ctx context.Context, node string) ([]v1alpha1.ValidationRequest, error) {
	list := &v1alpha1.ValidationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list the ValidationRequests: %w", err)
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
