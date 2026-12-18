//go:build e2e

package pipeline

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainerMargin is the time that a check waits after the deadline of a drain step. The drain stage requeues its pass
// at the deadline, and the margin covers the queue of the stage and its API calls.
const drainerMargin = 30 * time.Second

// gpusPerNode is the number of GPUs that the example DRA driver publishes on each real node.
const gpusPerNode = 8

// The GPUs of the incidents. NVSentinel reports the GPU by its index, here by an ID.
const (
	gpu0 = "gpu-0"
	gpu1 = "gpu-1"
)

// The recovery actions of the incidents. A REBOOT is RESTART_VM or RESTART_BM of NVSentinel, which a remediation plugin
// supports. No remediation plugin supports CONTACT_SUPPORT.
const (
	reboot         = framework.DefaultAction
	contactSupport = "CONTACT_SUPPORT"
)

// gpuFailure returns a critical failure of the GPU id. Its recovery is action on the whole node, as for a fatal health
// event of a GPU of NVSentinel with the recommended action RESTART_VM. The incident service records it as NodeFailed.
func gpuFailure(node, id, action string) *framework.IncidentBuilder {
	return framework.NewIncident(node).WithDevice(framework.GPU, id).
		WithLadder(framework.Step(incidentv1.ScopeType_NODE, action))
}

// getIncident reads the Incident of the node.
func getIncident(ctx context.Context, node string) *v1alpha1.Incident {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())

	return incident
}

// conditionReason returns the reason of the condition of the Incident of the node, or "" when it has no such
// condition.
func conditionReason(ctx context.Context, node, conditionType string) string {
	if condition := f.Condition(ctx, node, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}

// waitForCordon waits until spec.unschedulable of the node equals cordoned, as WaitForNodesCordonState of NVSentinel.
func waitForCordon(ctx context.Context, node string, cordoned bool) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		n, err := f.GetNode(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(n.Spec.Unschedulable).To(Equal(cordoned))
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed(), "the cordon of node %s", node)
}

// haveTaint matches a list of taints with the taint.
func haveTaint(taint corev1.Taint) OmegaMatcher {
	return ContainElement(And(HaveField("Key", taint.Key), HaveField("Value", taint.Value),
		HaveField("Effect", taint.Effect)))
}

// openFailure matches an open failure of an Incident of the given type, with an impact on each entity and on no other
// entity.
func openFailure(incidentType v1alpha1.IncidentType, entities ...v1alpha1.EntitySelector) OmegaMatcher {
	impacts := make([]any, 0, len(entities))
	for _, entity := range entities {
		impacts = append(impacts, HaveField("Selector", entity))
	}

	return And(HaveField("Type", incidentType), HaveField("Status", metav1.ConditionTrue),
		HaveField("Impact", ConsistOf(impacts...)))
}

// remediationRequestsOfNode returns the names of the RemediationRequests of the node: the requests that its Incident
// controls, and the request of the first attempt.
func remediationRequestsOfNode(ctx context.Context, node string) ([]string, error) {
	requests, err := f.RemediationRequestsOfIncident(ctx, node)
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(requests)+1)
	for _, request := range requests {
		names = append(names, request.Name)
	}

	name := framework.RemediationRequestName(node, 1)

	err = f.Client.Get(ctx, types.NamespacedName{Name: name}, &v1alpha1.RemediationRequest{})
	if err == nil && !slices.Contains(names, name) {
		names = append(names, name)
	}

	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}

	return names, nil
}

// consistentlyNoRemediationRequest checks for timeout that the node has no RemediationRequest, as WaitForNoCR of
// NVSentinel checks for the RebootNode of the node.
func consistentlyNoRemediationRequest(ctx context.Context, node string, timeout time.Duration) {
	GinkgoHelper()

	Consistently(ctx, func() ([]string, error) {
		return remediationRequestsOfNode(ctx, node)
	}).WithTimeout(timeout).WithPolling(framework.Interval).Should(BeEmpty(),
		"the node %s must have no RemediationRequest", node)
}

// drainStart returns the start of the drain of the node. The timeouts of the pod policies count from it.
func drainStart(ctx context.Context, node string) time.Time {
	GinkgoHelper()

	drain := getIncident(ctx, node).Status.Drain
	Expect(drain).NotTo(BeNil(), "the Incident %s has no drain", node)
	Expect(drain.StartTime).NotTo(BeNil(), "the drain of the node %s has no start time", node)

	return drain.StartTime.Time
}

// pastTimeout returns a time when the DeleteAfterTimeout step of a drain that started at start is past its timeout:
// the timeout, and the margin of the drain stage.
func pastTimeout(start time.Time) time.Time {
	return start.Add(deleteAfterTimeout + drainerMargin + 5*time.Second)
}

// consistentlyPodsRunning checks until the deadline, and for at least framework.NeverTimeout, that each pod is Running
// with no deletion timestamp. It ports AssertPodsNeverDeleted of NVSentinel with the deadline of a drain.
func consistentlyPodsRunning(ctx context.Context, namespace string, pods []string, deadline time.Time) {
	GinkgoHelper()

	timeout := max(time.Until(deadline), framework.NeverTimeout)

	Consistently(ctx, func() error {
		for _, name := range pods {
			pod, err := f.GetPod(ctx, namespace, name)
			if err != nil {
				return err
			}

			if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
				return fmt.Errorf("the pod %s/%s is %s, with the deletion timestamp %v", namespace, name,
					pod.Status.Phase, pod.DeletionTimestamp)
			}
		}

		return nil
	}).WithTimeout(timeout).WithPolling(framework.Interval).Should(Succeed())
}
