//go:build e2e

package incidents

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeconditions"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The conditions of the specs: the types of failure of an Incident.
const (
	nodeFailed     = corev1.NodeConditionType(v1alpha1.IncidentTypeNodeFailed)
	nodeDegraded   = corev1.NodeConditionType(v1alpha1.IncidentTypeNodeDegraded)
	deviceFailed   = corev1.NodeConditionType(v1alpha1.IncidentTypeDeviceFailed)
	conditionsGPU  = "gpu-e2e-conditions"
	degradedReason = "ThermalLimitReached"
)

// nodeCondition returns the condition of the given type of the node, or nil when the node has none.
func nodeCondition(ctx context.Context, node string, conditionType corev1.NodeConditionType) (*corev1.NodeCondition,
	error) {
	n, err := f.GetNode(ctx, node)
	if err != nil {
		return nil, err
	}

	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == conditionType {
			return &n.Status.Conditions[i], nil
		}
	}

	return nil, nil
}

// waitForNodeCondition waits until the node has the condition of the given type with the status and the reason, and
// returns it.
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
			if condition.Type == nodeFailed || condition.Type == nodeDegraded || condition.Type == deviceFailed {
				found = append(found, condition.Type)
			}
		}

		return found, nil
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(BeEmpty())
}

// patchNodeStatus patches the status of the node with a strategic merge patch, as a person or another tool does.
func patchNodeStatus(ctx context.Context, node, patch string) {
	GinkgoHelper()

	Expect(f.Client.Status().Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node}},
		client.RawPatch(types.StrategicMergePatchType, []byte(patch)), client.FieldOwner(framework.FieldOwner))).
		To(Succeed())
}

// The node condition controller runs in its own Deployment, on the replica that leads. The specs use KWOK nodes. KWOK
// patches the status of its nodes with a strategic merge patch, which merges the conditions by type. Thus the
// conditions of the controller stay on a KWOK node, as on a node with a kubelet. The specs need no policy: a condition
// does not depend on the quarantine.
var _ = Describe("The node condition controller", func() {
	It("applies a failure of the node to the condition NodeFailed, and keeps the conditions of KWOK",
		func(ctx SpecContext) {
			node := f.SelectNode(ctx, framework.KWOK)

			f.Report(ctx, framework.NewIncident(node))

			condition := waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)
			Expect(condition.Message).To(Equal(fmt.Sprintf("Node %s: %s (recovery: %s)", node, framework.DefaultReason,
				framework.DefaultAction)))

			incident, err := f.GetIncident(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))

			Consistently(ctx, func() (*corev1.Node, error) {
				return f.GetNode(ctx, node)
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(And(
				HaveField("Status.Conditions", ContainElement(And(HaveField("Type", corev1.NodeReady),
					HaveField("Status", corev1.ConditionTrue)))),
				HaveField("Status.Conditions", ContainElement(HaveField("Type", nodeFailed)))))
		})

	// NVSentinel: gpu_health_monitor_test.go: TestGPUHealthMonitorMultipleErrors: Inject multiple errors and verify all conditions appear
	// NVSentinel writes a node Event for a non-fatal event. The incident service keeps a degraded failure in the
	// Incident, so it gets its own condition.
	It("applies a degradation and a failure of a device to their own conditions", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		f.Report(ctx, framework.NewIncident(node).WithReason(degradedReason).Warning(),
			framework.NewGPUIncident(node, conditionsGPU))

		waitForNodeCondition(ctx, node, nodeDegraded, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

		condition := waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionTrue,
			nodeconditions.ReasonFailureOpen)
		Expect(condition.Message).To(Equal(fmt.Sprintf("%s %s: %s (recovery: %s)", framework.GPU, conditionsGPU,
			framework.DefaultReason, framework.ComponentReset)))
	})

	// NVSentinel: smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	// The open failure of the node keeps the Incident, so the resolved failure of the GPU shows on the Node.
	It("sets the condition of a resolved failure False, while another failure stays open", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		f.Report(ctx, framework.NewIncident(node), framework.NewGPUIncident(node, conditionsGPU))
		waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

		f.Report(ctx, framework.NewGPUIncident(node, conditionsGPU).Resolved())

		waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionFalse, nodeconditions.ReasonFailureResolved)
		waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)
	})

	// The Incident is the source of truth: the controller applies again a condition that someone removes or changes.
	DescribeTable("applies a condition again that someone else removes or changes",
		func(ctx SpecContext, patch string) {
			node := f.SelectNode(ctx, framework.KWOK)

			f.Report(ctx, framework.NewIncident(node))
			want := waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

			patchNodeStatus(ctx, node, patch)

			Eventually(ctx, func() (*corev1.NodeCondition, error) {
				return nodeCondition(ctx, node, nodeFailed)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(
				HaveField("Status", want.Status), HaveField("Reason", want.Reason),
				HaveField("Message", want.Message)))
		},
		Entry("a removal", `{"status":{"conditions":[{"type":"NodeFailed","$patch":"delete"}]}}`),
		Entry("a change", `{"status":{"conditions":[{"type":"NodeFailed","status":"False","message":"edited"}]}}`),
	)

	// The deletion is the exit of an Incident: the controller removes its conditions, and then its finalizer.
	It("removes the conditions of the Incident from the node when someone deletes the Incident", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		f.Report(ctx, framework.NewIncident(node), framework.NewGPUIncident(node, conditionsGPU))
		waitForNodeCondition(ctx, node, deviceFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

		incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
		Expect(f.Client.Delete(ctx, incident)).To(Succeed())
		waitForIncidentGone(ctx, node)

		waitForNoNodeCondition(ctx, node)
		waitForNodeCondition(ctx, node, corev1.NodeReady, corev1.ConditionTrue, "KubeletReady")
	})

	// The suite turns on no stage, so the pipeline stops at the quarantine, and the TTL controller keeps the resolved
	// Incident. Its deletion is the exit: the node keeps no condition of the Incident.
	It("leaves no condition on the node after the end of the failures and the deletion of the Incident",
		func(ctx SpecContext) {
			node := f.SelectNode(ctx, framework.KWOK)

			f.Report(ctx, framework.NewIncident(node))
			waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

			f.Report(ctx, framework.NewIncident(node).Resolved())
			waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionFalse, nodeconditions.ReasonFailureResolved)

			Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
			waitForNoNodeCondition(ctx, node)
		})

	// Rule 1 of the TTL controller. The conditions go with the Node, so the finalizer of the controller does not keep the
	// Incident. The cleanup of the spec creates the KWOK node again, with no condition of the Incident.
	It("lets the Incident of a node that someone deletes go", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		f.Report(ctx, framework.NewIncident(node))
		waitForNodeCondition(ctx, node, nodeFailed, corev1.ConditionTrue, nodeconditions.ReasonFailureOpen)

		Expect(f.DeleteNode(ctx, node)).To(Succeed())
		waitForIncidentGone(ctx, node)
	})
})
