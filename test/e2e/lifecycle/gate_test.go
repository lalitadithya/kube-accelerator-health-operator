//go:build e2e

package lifecycle

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilrand "k8s.io/apimachinery/pkg/util/rand"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The racks of the new nodes of the specs of the gate: one rule runs the smoke test, and the others the runner test.
const (
	// passingRack is the rack of a new node that runs the smoke test, which passes.
	passingRack = "rack-passing"
	// failingRack is the rack of a new node that runs the runner test, which the spec fails.
	failingRack = "rack-failing"
	// batchRack is the rack of two new nodes that run the runner test together, which the spec passes.
	batchRack = "rack-batch"
)

var _ = Describe("New nodes after their tests", Ordered, func() {
	var (
		gate             corev1.Taint
		passing, failing string
		batch            []string
	)

	BeforeAll(func(ctx SpecContext) {
		gate = gateTaint(ctx)

		f.InstallCRD(ctx, runnerGVK)
		allowLifecycle(ctx, runnerGVK)

		f.UsePolicies(ctx, gatePolicy(), smokeTest(), runnerTest())

		suffix := utilrand.String(5)
		passing = "kwok-new-" + suffix + "-passing"
		failing = "kwok-new-" + suffix + "-failing"
		batch = []string{"kwok-new-" + suffix + "-batch-x", "kwok-new-" + suffix + "-batch-y"}
		createNewNode(ctx, passing, passingRack, gate, true)
		createNewNode(ctx, failing, failingRack, gate, true)

		for _, node := range batch {
			createNewNode(ctx, node, batchRack, gate, true)
		}
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are uncordoned and annotations and labels are removed
	It("lose the gate taint when they pass a Job test", func(ctx SpecContext) {
		request := waitForNewNodeRequest(ctx, []string{passing})
		waitForNewNodeCondition(ctx, passing, request.Name, HaveField("Status", corev1.ConditionTrue),
			HaveField("Reason", v1alpha1.ReasonSucceeded))

		node, err := f.GetNode(ctx, passing)
		Expect(err).NotTo(HaveOccurred())
		Expect(node.Spec.Taints).NotTo(ContainElement(gate))
	})

	It("keep the gate taint when they fail a runner test", func(ctx SpecContext) {
		request := waitForNewNodeRequest(ctx, []string{failing})

		var resources []unstructured.Unstructured

		Eventually(ctx, func(g Gomega) {
			var err error

			resources, err = runnerResources(ctx, request.Name)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resources).To(HaveLen(1))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(completeRunnerResource(ctx, resources[0].GetName(), runnerFailed)).To(Succeed())
		waitForNewNodeCondition(ctx, failing, request.Name, HaveField("Status", corev1.ConditionFalse),
			HaveField("Reason", v1alpha1.ReasonFailed))

		node, err := f.GetNode(ctx, failing)
		Expect(err).NotTo(HaveOccurred())
		Expect(node.Spec.Taints).To(ContainElement(gate))
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Certification is created for the NVCRE tests with correct node and category membership
	It("of one rack lose the gate taint when they pass one run of a runner test", func(ctx SpecContext) {
		request := waitForNewNodeRequest(ctx, batch)

		var resources []unstructured.Unstructured

		Eventually(ctx, func(g Gomega) {
			var err error

			resources, err = runnerResources(ctx, request.Name)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resources).To(HaveLen(1))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		nodeNames, _, err := unstructured.NestedStringSlice(resources[0].Object, "spec", "target", "nodeNames")
		Expect(err).NotTo(HaveOccurred())
		Expect(nodeNames).To(ConsistOf(batch), "one %s tests the nodes of the rack", runnerGVK.Kind)

		Expect(completeRunnerResource(ctx, resources[0].GetName(), runnerSucceeded)).To(Succeed())

		for _, name := range batch {
			waitForNewNodeCondition(ctx, name, request.Name, HaveField("Status", corev1.ConditionTrue),
				HaveField("Reason", v1alpha1.ReasonSucceeded))

			node, err := f.GetNode(ctx, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Taints).NotTo(ContainElement(gate))
		}
	})
})

// gatePolicy returns the LifecyclePolicy of the specs of the gate: the smoke test on a rack, the runner test on two.
func gatePolicy() *v1alpha1.LifecyclePolicy {
	return &v1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-gate"},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: []v1alpha1.LifecycleRule{
			rackRule("passing-rack", passingRack, smokeTestName),
			rackRule("failing-rack", failingRack, runnerTestName),
			rackRule("batch-rack", batchRack, runnerTestName),
		}},
	}
}

// rackRule returns the NewNode rule name that runs the test on the new nodes of the rack.
func rackRule(name, rack, test string) v1alpha1.LifecycleRule {
	return v1alpha1.LifecycleRule{
		Name:    name,
		Trigger: v1alpha1.LifecycleTriggerNewNode,
		Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode,
			Expression: "'" + rackLabel + "' in node.metadata.labels && node.metadata.labels['" + rackLabel + "'] == '" +
				rack + "'"}}},
		Tests: []v1alpha1.ValidationTestReference{{Name: test}},
	}
}
