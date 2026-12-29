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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainerMargin is the time that a check waits after a drain deadline, for the queue and the API calls of the stage.
const drainerMargin = 30 * time.Second

// gpusPerNode is the number of GPUs that the example DRA driver publishes on each real node.
const gpusPerNode = 8

// The IDs of the failed GPUs.
const (
	// gpu0 is the ID of the first GPU of a node.
	gpu0 = "gpu-0"
	// gpu1 is the ID of the second GPU of a node.
	gpu1 = "gpu-1"
)

// The recovery actions of the incidents.
const (
	// reboot is the action REBOOT, which a remediation plugin supports.
	reboot = framework.DefaultAction
	// contactSupport is the action CONTACT_SUPPORT, which no remediation plugin supports.
	contactSupport = "CONTACT_SUPPORT"
)

// gpuFailure returns the NodeFailed report of the failed GPU gpuID, with the action on the node.
func gpuFailure(nodeName, gpuID, action string) *framework.IncidentBuilder {
	return framework.NewIncident(nodeName).
		WithDevice(framework.GPU, gpuID).
		WithLadder(framework.Step(incidentv1.ScopeType_NODE, action))
}

// getIncident reads the Incident of the node.
func getIncident(ctx context.Context, nodeName string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())

	return incident
}

// conditionReason returns the reason of a condition of the Incident of the node, or "" when the condition is absent.
func conditionReason(ctx context.Context, nodeName, conditionType string) string {
	if condition := f.Condition(ctx, nodeName, conditionType); condition != nil {
		return condition.Reason
	}

	return ""
}

// waitForCordon waits until spec.unschedulable of the node equals cordoned.
// NVSentinel: tests/helpers/kube.go: WaitForNodesCordonState
func waitForCordon(ctx context.Context, nodeName string, cordoned bool) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Spec.Unschedulable).To(Equal(cordoned))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the cordon of node %s", nodeName)
}

// waitForNormalEvent waits for a `Normal` Event with reason on the Incident of the node, in the namespace default.
func waitForNormalEvent(ctx context.Context, nodeName, reason string) {
	GinkgoHelper()

	incidentEvents := metav1.ListOptions{
		FieldSelector: "involvedObject.kind=Incident,involvedObject.uid=" + string(getIncident(ctx, nodeName).UID),
	}

	Eventually(ctx, func(g Gomega) {
		events, err := f.Clientset.CoreV1().Events(metav1.NamespaceDefault).List(ctx, incidentEvents)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(events.Items).To(ContainElement(And(
			HaveField("Type", corev1.EventTypeNormal),
			HaveField("Reason", reason),
		)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the Normal Event %s on the Incident of node %s", reason, nodeName)
}

// waitForState waits until the state label of the node has the value state.
func waitForState(ctx context.Context, nodeName string, state incidentv1alpha1.NodeState) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Labels).To(HaveKeyWithValue(incidentv1alpha1.NodeStateLabel, string(state)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the state of node %s", nodeName)
}

// haveTaint matches a list of taints with the taint.
func haveTaint(taint corev1.Taint) OmegaMatcher {
	return ContainElement(And(
		HaveField("Key", taint.Key),
		HaveField("Value", taint.Value),
		HaveField("Effect", taint.Effect),
	))
}

// onlyNodeFailedEntry matches the entries of an Incident whose impacts are all in the NodeFailed entry of the node.
func onlyNodeFailedEntry(nodeName string, impacts ...OmegaMatcher) OmegaMatcher {
	elements := make([]any, 0, len(impacts))
	for _, impact := range impacts {
		elements = append(elements, impact)
	}

	return And(
		ContainElement(And(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Selector", HaveValue(Equal(framework.NodeSelector(nodeName)))),
			HaveField("Impact", ConsistOf(elements...)),
		)),
		HaveEach(Or(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Impact", BeEmpty()),
		)),
	)
}

// nodeImpact matches an impact of a node entry with the reason of the agent: it names no GPU.
func nodeImpact(reason string, resolved bool) OmegaMatcher {
	return And(
		HaveField("Entity", BeEmpty()),
		HaveField("Reason", reason),
		HaveField("Agent", framework.Agent),
		HaveField("Resolved", resolved),
	)
}

// remediationRequestsOfNode returns the names of the RemediationRequests of the Incident, and of the reboot.
func remediationRequestsOfNode(ctx context.Context, nodeName string) ([]string, error) {
	remediationRequests, err := f.RemediationRequestsOfIncident(ctx, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to find the RemediationRequests of the node %s: %w", nodeName, err)
	}

	names := make([]string, 0, len(remediationRequests)+1)
	for _, remediationRequest := range remediationRequests {
		names = append(names, remediationRequest.Name)
	}

	rebootRemediationRequestName := framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), reboot)
	rebootRemediationRequestKey := types.NamespacedName{Name: rebootRemediationRequestName}

	err = f.Client.Get(ctx, rebootRemediationRequestKey, &incidentv1alpha1.RemediationRequest{})
	if err == nil && !slices.Contains(names, rebootRemediationRequestName) {
		names = append(names, rebootRemediationRequestName)
	}

	if client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("failed to read the RemediationRequest %s: %w", rebootRemediationRequestName, err)
	}

	return names, nil
}

// drainStart returns the start of the drain of the Incident of the node, from which the timeouts count.
func drainStart(ctx context.Context, nodeName string) time.Time {
	GinkgoHelper()

	incident := getIncident(ctx, nodeName)
	Expect(incident.Status.Drain).NotTo(BeNil(), "the Incident %s has no drain", nodeName)
	Expect(incident.Status.Drain.StartedAt).NotTo(BeNil(), "the drain of the Incident %s has no start", nodeName)

	return incident.Status.Drain.StartedAt.Time
}

// pastTimeout returns a time after the DeleteAfterTimeout timeout and drainerMargin from the start of the drain.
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
				return fmt.Errorf("failed to read the pod %s/%s: %w", namespace, name, err)
			}

			if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
				return fmt.Errorf(
					"the pod %s/%s is %s, with the deletion timestamp %v",
					namespace,
					name,
					pod.Status.Phase,
					pod.DeletionTimestamp,
				)
			}
		}

		return nil
	}).
		WithTimeout(timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}
