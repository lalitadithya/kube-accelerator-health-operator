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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The node conditions of the entry types of an Incident, and the values of the specs.
const (
	// nodeFailed is the node condition of a failure of the node.
	nodeFailed = corev1.NodeConditionType(incidentv1alpha1.IncidentTypeNodeFailed)
	// nodeDegraded is the node condition of a degradation of the node.
	nodeDegraded = corev1.NodeConditionType(incidentv1alpha1.IncidentTypeNodeDegraded)
	// deviceFailed is the node condition of a failure of a device.
	deviceFailed = corev1.NodeConditionType(incidentv1alpha1.IncidentTypeDeviceFailed)
	// deviceDegraded is the node condition of a degradation of a device.
	deviceDegraded = corev1.NodeConditionType(incidentv1alpha1.IncidentTypeDeviceDegraded)
	// conditionsGPU is the UUID of the GPU of the specs.
	conditionsGPU = "gpu-e2e-conditions"
	// degradedReason is the reason of the degradation of the specs.
	degradedReason = "ThermalLimitReached"
	// gpuReason is the reason of a GPU failure next to a node failure: the end of each finds only its own impact.
	gpuReason = "GpuDoubleBitEccError"
)

// nodeCondition returns the condition of the given type of the node, or nil when the node has none.
func nodeCondition(
	ctx context.Context,
	nodeName string,
	conditionType corev1.NodeConditionType,
) (*corev1.NodeCondition, error) {
	node, err := f.GetNode(ctx, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to find the condition %s of the node %s: %w", conditionType, nodeName, err)
	}

	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == conditionType {
			return &node.Status.Conditions[i], nil
		}
	}

	return nil, nil
}

// waitForNodeCondition waits until the node has the condition of the type with the status and the reason.
func waitForNodeCondition(
	ctx context.Context,
	nodeName string,
	conditionType corev1.NodeConditionType,
	conditionStatus corev1.ConditionStatus,
	reason string,
) *corev1.NodeCondition {
	GinkgoHelper()

	var found *corev1.NodeCondition

	Eventually(ctx, func() error {
		var err error
		if found, err = nodeCondition(ctx, nodeName, conditionType); err != nil {
			return err
		}

		hasCondition := found != nil && found.Status == conditionStatus && found.Reason == reason
		if !hasCondition {
			return fmt.Errorf(
				"the node %s has the condition %s %v, not %s (%s)",
				nodeName,
				conditionType,
				found,
				conditionStatus,
				reason,
			)
		}

		return nil
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	return found
}

// waitForNoNodeCondition waits until the node has no condition of the controller.
func waitForNoNodeCondition(ctx context.Context, nodeName string) {
	GinkgoHelper()

	controllerConditions := []corev1.NodeConditionType{nodeFailed, nodeDegraded, deviceFailed, deviceDegraded}

	Eventually(ctx, func() ([]corev1.NodeConditionType, error) {
		node, err := f.GetNode(ctx, nodeName)
		if err != nil {
			return nil, err
		}

		var found []corev1.NodeConditionType

		for _, condition := range node.Status.Conditions {
			if slices.Contains(controllerConditions, condition.Type) {
				found = append(found, condition.Type)
			}
		}

		return found, nil
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(BeEmpty())
}

// waitForIncidentGone waits until the node has no Incident.
func waitForIncidentGone(ctx context.Context, nodeName string) {
	GinkgoHelper()

	Expect(f.WaitForGone(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})).To(Succeed())
}

// The node condition controller runs in the controller-manager, on the replica that leads, and needs no policy.
var _ = Describe("The node condition controller", func() {
	// NVSentinel: tests/gpu_health_monitor_test.go: TestGPUHealthMonitorMultipleErrors: Inject multiple errors and verify all conditions appear
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	It("applies each entry type to its own condition and keeps the conditions of KWOK, sets the condition of a "+
		"resolved entry False, and removes the conditions when someone deletes the Incident",
		func(ctx SpecContext) {
			nodeName := f.SelectNode(ctx, framework.KWOK)

			By("Step 1: a failure and a degradation of the node, and a failure of a GPU, open their own conditions")

			nodeDegradation := framework.NewIncident(nodeName).
				WithReason(degradedReason).
				Warning()
			gpuFailure := framework.NewGPUIncident(nodeName, conditionsGPU).WithReason(gpuReason)
			f.Report(ctx, framework.NewIncident(nodeName), nodeDegradation, gpuFailure)

			condition := waitForNodeCondition(
				ctx,
				nodeName,
				nodeFailed,
				corev1.ConditionTrue,
				incidentcontroller.ReasonFailureOpen,
			)
			nodeMessage := fmt.Sprintf("Node %s: %s (recovery: %s)", nodeName, framework.DefaultReason, framework.DefaultAction)
			Expect(condition.Message).To(Equal(nodeMessage))

			waitForNodeCondition(ctx, nodeName, nodeDegraded, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

			condition = waitForNodeCondition(
				ctx,
				nodeName,
				deviceFailed,
				corev1.ConditionTrue,
				incidentcontroller.ReasonFailureOpen,
			)
			gpuMessage := fmt.Sprintf(
				"%s %s: %s (recovery: %s)",
				framework.GPU,
				conditionsGPU,
				gpuReason,
				framework.ComponentReset,
			)
			Expect(condition.Message).To(Equal(gpuMessage))

			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Finalizers).To(ContainElement(incidentv1alpha1.NodeConditionsFinalizer))

			keepsConditions := And(
				HaveField("Status.Conditions", ContainElement(And(
					HaveField("Type", corev1.NodeReady),
					HaveField("Status", corev1.ConditionTrue),
				))),
				HaveField("Status.Conditions", ContainElement(HaveField("Type", nodeFailed))),
			)

			Consistently(ctx, func() (*corev1.Node, error) {
				return f.GetNode(ctx, nodeName)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(keepsConditions)

			By("Step 2: the end of the GPU failure sets its condition False, while the failure of the node stays open")

			gpuRecovery := framework.NewGPUIncident(nodeName, conditionsGPU).
				WithReason(gpuReason).
				Resolved()
			f.Report(ctx, gpuRecovery)

			waitForNodeCondition(ctx, nodeName, deviceFailed, corev1.ConditionFalse, incidentcontroller.ReasonFailureResolved)
			waitForNodeCondition(ctx, nodeName, nodeFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

			By("Step 3: the deletion of the Incident removes its conditions, and the condition Ready of KWOK stays")
			Expect(f.Client.Delete(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})).To(Succeed())
			waitForIncidentGone(ctx, nodeName)

			waitForNoNodeCondition(ctx, nodeName)
			waitForNodeCondition(ctx, nodeName, corev1.NodeReady, corev1.ConditionTrue, "KubeletReady")
		})

	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: create pod in deleteAfterTimeout namespace
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: trigger drain with fatal health event
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: wait for draining state
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: delete node from cluster
	// NVSentinel: tests/fault_management_test.go: TestNodeDeletedDuringDrain: verify no RebootNode CR created after timeout
	It("lets the garbage collector delete the Incident of a node that someone deletes, because the Node owns it, and "+
		"the incident service writes no Incident for the node",
		func(ctx SpecContext) {
			nodeName := f.SelectNode(ctx, framework.KWOK)

			f.Report(ctx, framework.NewIncident(nodeName))
			waitForNodeCondition(ctx, nodeName, nodeFailed, corev1.ConditionTrue, incidentcontroller.ReasonFailureOpen)

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())

			ownerReference := metav1.OwnerReference{
				APIVersion: "v1",
				Kind:       "Node",
				Name:       nodeName,
				UID:        node.UID,
			}
			Expect(incident.OwnerReferences).
				To(ConsistOf(ownerReference), "only the garbage collector deletes the Incident of a deleted Node")

			Expect(f.DeleteNode(ctx, nodeName)).To(Succeed())
			waitForIncidentGone(ctx, nodeName)

			err = f.TryReport(ctx, framework.NewIncident(nodeName))
			Expect(status.Code(err)).To(Equal(codes.Unavailable), "error: %v", err)
			Expect(status.Convert(err).Message()).To(ContainSubstring("the Node does not exist"))

			_, err = f.GetIncident(ctx, nodeName)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
		})
})
