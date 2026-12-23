//go:build e2e

package incidents

import (
	"context"
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The node conditions of the types of failure of an Incident, and the values of the specs.
const (
	// nodeFailed is the node condition of a failure of the node.
	nodeFailed = corev1.NodeConditionType(v1alpha1.IncidentTypeNodeFailed)
	// nodeDegraded is the node condition of a degradation of the node.
	nodeDegraded = corev1.NodeConditionType(v1alpha1.IncidentTypeNodeDegraded)
	// deviceFailed is the node condition of a failure of a device.
	deviceFailed = corev1.NodeConditionType(v1alpha1.IncidentTypeDeviceFailed)
	// deviceDegraded is the node condition of a degradation of a device.
	deviceDegraded = corev1.NodeConditionType(v1alpha1.IncidentTypeDeviceDegraded)
	// conditionsGPU is the UUID of the GPU of the specs.
	conditionsGPU = "gpu-e2e-conditions"
	// degradedReason is the reason of the degradation of the specs.
	degradedReason = "ThermalLimitReached"
	// gpuReason is the reason of a GPU failure next to a node failure: the end of each finds only its own impact.
	gpuReason = "GpuDoubleBitEccError"
)

// nodeCondition returns the condition of the given type of the node, or nil when the node has none.
func nodeCondition(ctx context.Context, node string, conditionType corev1.NodeConditionType) (*corev1.NodeCondition,
	error) {
	n, err := f.GetNode(ctx, node)
	if err != nil {
		return nil, fmt.Errorf("failed to find the condition %s of the node %s: %w", conditionType, node, err)
	}

	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == conditionType {
			return &n.Status.Conditions[i], nil
		}
	}

	return nil, nil
}

// waitForNodeCondition waits until the node has the condition of the type with the status and the reason.
func waitForNodeCondition(ctx context.Context, node string, conditionType corev1.NodeConditionType,
	conditionStatus corev1.ConditionStatus, reason string) *corev1.NodeCondition {
	GinkgoHelper()

	var found *corev1.NodeCondition

	Eventually(ctx, func() error {
		var err error
		if found, err = nodeCondition(ctx, node, conditionType); err != nil {
			return err
		}

		if found == nil || found.Status != conditionStatus || found.Reason != reason {
			return fmt.Errorf("the node %s has the condition %s %v, not %s (%s)", node, conditionType, found,
				conditionStatus, reason)
		}

		return nil
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

	return found
}

// waitForNoNodeCondition waits until the node has no condition of the controller.
func waitForNoNodeCondition(ctx context.Context, node string) {
	GinkgoHelper()

	Eventually(ctx, func() ([]corev1.NodeConditionType, error) {
		n, err := f.GetNode(ctx, node)
		if err != nil {
			return nil, err
		}

		var found []corev1.NodeConditionType

		for _, condition := range n.Status.Conditions {
			if slices.Contains([]corev1.NodeConditionType{nodeFailed, nodeDegraded, deviceFailed, deviceDegraded},
				condition.Type) {
				found = append(found, condition.Type)
			}
		}

		return found, nil
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(BeEmpty())
}

// waitForIncidentGone waits until the node has no Incident.
func waitForIncidentGone(ctx context.Context, node string) {
	GinkgoHelper()

	Expect(f.WaitForGone(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
}

// The node condition controller runs in the controller-manager, on the replica that leads, and needs no policy.
var _ = Describe("The node condition controller", func() {
	// NVSentinel: tests/gpu_health_monitor_test.go: TestGPUHealthMonitorMultipleErrors: Inject multiple errors and verify all conditions appear
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	It("applies each type of failure to its own condition and keeps the conditions of KWOK, sets the condition of a "+
		"resolved failure False, and removes the conditions when someone deletes the Incident", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		By("Step 1: a failure and a degradation of the node, and a failure of a GPU, open their own conditions")
		f.Report(ctx, framework.NewIncident(node), framework.NewIncident(node).WithReason(degradedReason).Warning(),
			framework.NewGPUIncident(node, conditionsGPU).WithReason(gpuReason))

		condition := waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)
		Expect(condition.Message).To(Equal(fmt.Sprintf("Node %s: %s (recovery: %s)", node, framework.DefaultReason,
			framework.DefaultAction)))

		waitForNodeCondition(ctx, node, nodeDegraded, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

		condition = waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)
		Expect(condition.Message).To(Equal(fmt.Sprintf("%s %s: %s (recovery: %s)", framework.GPU, conditionsGPU,
			gpuReason, framework.ComponentReset)))

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))

		Consistently(ctx, func() (*corev1.Node, error) {
			return f.GetNode(ctx, node)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(And(
			HaveField("Status.Conditions", ContainElement(And(HaveField("Type", corev1.NodeReady),
				HaveField("Status", corev1.ConditionTrue)))),
			HaveField("Status.Conditions", ContainElement(HaveField("Type", nodeFailed)))))

		By("Step 2: the end of the GPU failure sets its condition False, while the failure of the node stays open")
		f.Report(ctx, framework.NewGPUIncident(node, conditionsGPU).WithReason(gpuReason).Resolved())

		waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionFalse, incidentcontroller.ReasonFailureResolved)
		waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

		By("Step 3: the deletion of the Incident removes its conditions, and the condition Ready of KWOK stays")
		Expect(f.Client.Delete(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
		waitForIncidentGone(ctx, node)

		waitForNoNodeCondition(ctx, node)
		waitForNodeCondition(ctx, node, corev1.NodeReady, corev1.ConditionTrue, "KubeletReady")
	})

	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: create pod in deleteAfterTimeout namespace
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: trigger drain with fatal health event
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: wait for draining state
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: delete node from cluster
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: verify no RebootNode CR created after timeout
	It("lets the garbage collector delete the Incident of a node that someone deletes, because the Node owns it, and "+
		"the incident service writes no Incident for the node", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		f.Report(ctx, framework.NewIncident(node))
		waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

		owner, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.OwnerReferences).To(ConsistOf(metav1.OwnerReference{APIVersion: "v1", Kind: "Node",
			Name: node, UID: owner.UID}), "only the garbage collector deletes the Incident of a deleted Node")

		Expect(f.DeleteNode(ctx, node)).To(Succeed())
		waitForIncidentGone(ctx, node)

		err = f.TryReport(ctx, framework.NewIncident(node))
		Expect(status.Code(err)).To(Equal(codes.Unavailable), "error: %v", err)
		Expect(status.Convert(err).Message()).To(ContainSubstring("the Node does not exist"))

		_, err = f.GetIncident(ctx, node)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
	})
})
