//go:build e2e

package lifecycle

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("A ValidationRequest", Ordered, func() {
	var (
		nodes   []string
		request string
		waiting string
	)

	BeforeAll(func(ctx SpecContext) {
		f.InstallCRD(ctx, runnerGVK)
		allowLifecycle(ctx, runnerGVK)

		nodes = f.SelectNodes(ctx, framework.Real, 2)

		f.UsePolicies(ctx, smokeTest(), runnerTest())

		request = createValidationRequest(ctx, nodes, smokeTestName, runnerTestName)
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes have active-validation-request and validation-session annotations
	It("runs on its nodes, and holds them until it ends", func(ctx SpecContext) {
		vr := waitForPhase(ctx, request, v1alpha1.ValidationPhaseRunning)

		var tested []string
		for _, group := range vr.Status.TestGroups {
			tested = append(tested, group.Nodes...)
		}

		Expect(tested).To(ContainElements(nodes), "the test groups of the request test each node")

		waiting = createValidationRequest(ctx, nodes[:1], smokeTestName)
		waitForPhase(ctx, waiting, v1alpha1.ValidationPhasePending)

		Consistently(ctx, func(g Gomega) {
			vr, err := getValidationRequest(ctx, waiting)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhasePending))
			g.Expect(vr.Status.TestGroups).To(BeEmpty())
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Certification is created for the NVCRE tests with correct node and category membership
	It("creates a resource of the test runner with the template and the node of each run", func(ctx SpecContext) {
		var resources []unstructured.Unstructured

		Eventually(ctx, func(g Gomega) {
			var err error

			resources, err = runnerResources(ctx, request)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resources).To(HaveLen(len(nodes)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		var targets []string

		for i := range resources {
			resource := &resources[i]

			nodeNames, _, err := unstructured.NestedStringSlice(resource.Object, "spec", "target", "nodeNames")
			Expect(err).NotTo(HaveOccurred())
			Expect(nodeNames).To(HaveLen(1), "the %s %s tests one node", runnerGVK.Kind, resource.GetName())

			targets = append(targets, nodeNames...)

			categories, _, err := unstructured.NestedSlice(resource.Object, "spec", "categories")
			Expect(err).NotTo(HaveOccurred())
			Expect(categories).To(Equal(runnerCategories()), "the %s %s has the categories of the template",
				runnerGVK.Kind, resource.GetName())

			Expect(completeRunnerResource(ctx, resource.GetName())).To(Succeed())
		}

		Expect(targets).To(ConsistOf(nodes))
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest reaches Succeeded
	It("succeeds when each test passes on each node", func(ctx SpecContext) {
		vr := waitForPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)
		Expect(vr.Status.CompletionTime).NotTo(BeNil())

		for _, node := range nodes {
			for _, test := range []string{smokeTestName, runnerTestName} {
				Expect(vr.Status.Results).To(ContainElement(And(HaveField("Target", node), HaveField("Test", test),
					HaveField("Outcome", v1alpha1.ValidationOutcomePassed))), "the result of %s on %s", test, node)
			}
		}
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are uncordoned and annotations and labels are removed
	It("releases its nodes when it ends", func(ctx SpecContext) {
		vr := waitForPhase(ctx, waiting, v1alpha1.ValidationPhaseSucceeded)
		Expect(vr.Status.Results).To(ConsistOf(And(HaveField("Target", nodes[0]), HaveField("Test", smokeTestName),
			HaveField("Outcome", v1alpha1.ValidationOutcomePassed))))
	})
})
