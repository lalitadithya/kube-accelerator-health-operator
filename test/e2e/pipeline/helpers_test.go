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
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainerMargin is the time that a check waits after a drain deadline, for the queue and the API calls of the stage.
const drainerMargin = 30 * time.Second

// gpusPerNode is the number of GPUs that the example DRA driver publishes on each real node.
const gpusPerNode = 8

// The IDs of the failed GPUs, where NVSentinel names a GPU by its index.
const (
	// gpu0 is the ID of the first GPU of a node.
	gpu0 = "gpu-0"
	// gpu1 is the ID of the second GPU of a node.
	gpu1 = "gpu-1"
)

// The recovery actions of the incidents.
const (
	// reboot is the action REBOOT, which a remediation plugin supports: RESTART_VM or RESTART_BM of NVSentinel.
	reboot = framework.DefaultAction
	// contactSupport is the action CONTACT_SUPPORT, which no remediation plugin supports.
	contactSupport = "CONTACT_SUPPORT"
)

// gpuFailure returns a NodeFailed failure of the GPU id with the action on the node, as a fatal event of NVSentinel.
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

// conditionReason returns the reason of a condition of the Incident of the node, or "" when the condition is absent.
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

// waitForState waits until the state label of the node has the value state.
func waitForState(ctx context.Context, node string, state v1alpha1.NodeState) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		n, err := f.GetNode(ctx, node)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(n.Labels).To(HaveKeyWithValue(v1alpha1.NodeStateLabel, string(state)))
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed(), "the state of node %s", node)
}

// haveTaint matches a list of taints with the taint.
func haveTaint(taint corev1.Taint) OmegaMatcher {
	return ContainElement(And(HaveField("Key", taint.Key), HaveField("Value", taint.Value),
		HaveField("Effect", taint.Effect)))
}

// onlyNodeFailure matches the entries of an Incident whose impacts are all in the NodeFailed entry of the node.
func onlyNodeFailure(node string, impacts ...OmegaMatcher) OmegaMatcher {
	elements := make([]any, 0, len(impacts))
	for _, impact := range impacts {
		elements = append(elements, impact)
	}

	return And(
		ContainElement(And(HaveField("Type", v1alpha1.IncidentTypeNodeFailed),
			HaveField("Selector", HaveValue(Equal(framework.NodeSelector(node)))),
			HaveField("Impact", ConsistOf(elements...)))),
		HaveEach(Or(HaveField("Type", v1alpha1.IncidentTypeNodeFailed), HaveField("Impact", BeEmpty()))))
}

// nodeImpact matches an impact of a node failure with the reason of the reporter: it names no GPU.
func nodeImpact(reason string, resolved bool) OmegaMatcher {
	return And(HaveField("Entity", BeEmpty()), HaveField("Reason", reason), HaveField("Agent", framework.ReporterAgent),
		HaveField("Resolved", resolved))
}

// remediationRequestsOfNode returns the names of the RemediationRequests of the Incident, and of the reboot.
func remediationRequestsOfNode(ctx context.Context, node string) ([]string, error) {
	requests, err := f.RemediationRequestsOfIncident(ctx, node)
	if err != nil {
		return nil, fmt.Errorf("failed to find the RemediationRequests of the node %s: %w", node, err)
	}

	names := make([]string, 0, len(requests)+1)
	for _, request := range requests {
		names = append(names, request.Name)
	}

	name := framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)

	err = f.Client.Get(ctx, types.NamespacedName{Name: name}, &v1alpha1.RemediationRequest{})
	if err == nil && !slices.Contains(names, name) {
		names = append(names, name)
	}

	if client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("failed to read the RemediationRequest %s: %w", name, err)
	}

	return names, nil
}

// drainStart returns the creation of the Incident of the node, which has a drain: the timeouts count from it.
func drainStart(ctx context.Context, node string) time.Time {
	GinkgoHelper()

	incident := getIncident(ctx, node)
	Expect(incident.Status.Drain).NotTo(BeNil(), "the Incident %s has no drain", node)

	return incident.CreationTimestamp.Time
}

// pastTimeout returns a time after the DeleteAfterTimeout timeout and drainerMargin from the creation of the Incident.
func pastTimeout(start time.Time) time.Time {
	return start.Add(deleteAfterTimeout + drainerMargin + 5*time.Second)
}

// consistentlyPodsRunning checks until the deadline, for NeverTimeout at least, that each pod runs with no deletion.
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
