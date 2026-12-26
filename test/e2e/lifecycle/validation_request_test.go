//go:build e2e

package lifecycle

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var _ = Describe("A ValidationRequest", Ordered, func() {
	var (
		targetNodeNames       []string
		validationRequestName string
	)

	BeforeAll(func(ctx SpecContext) {
		f.InstallCRD(ctx, runnerGVK)
		f.AllowValidation(ctx, runnerGVK)

		targetNodeNames = f.SelectNodes(ctx, framework.Real, 2)

		f.UsePolicies(ctx, smokeTest(), runnerTest())

		validationRequestName = createValidationRequest(ctx, targetNodeNames, smokeTestName, runnerTestName)
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest has 3 test groups with correct node group membership
	It("runs on its nodes with its test groups", func(ctx SpecContext) {
		validationRequest := waitForPhase(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning)

		Expect(validationRequest.Status.TestGroups).To(
			ConsistOf(
				And(HaveField("Tests", []string{smokeTestName}), HaveField("Nodes", []string{targetNodeNames[0]})),
				And(HaveField("Tests", []string{smokeTestName}), HaveField("Nodes", []string{targetNodeNames[1]})),
				And(HaveField("Tests", []string{runnerTestName}), HaveField("Nodes", ConsistOf(targetNodeNames))),
			),
			"one test group of the Job test for each node, and one of the runner test for both nodes",
		)
	})

	It("lets a second request on one of its nodes run and succeed while it still runs", func(ctx SpecContext) {
		secondValidationRequestName := createValidationRequest(ctx, targetNodeNames[:1], smokeTestName)

		secondValidationRequest := waitForPhase(ctx, secondValidationRequestName, incidentv1alpha1.ValidationPhaseSucceeded)
		Expect(secondValidationRequest.Status.Results).To(ConsistOf(And(
			HaveField("Target", targetNodeNames[0]),
			HaveField("Test", smokeTestName),
			HaveField("Outcome", incidentv1alpha1.ValidationOutcomePassed),
		)))

		validationRequest, err := getValidationRequest(ctx, validationRequestName)
		Expect(err).NotTo(HaveOccurred())
		Expect(validationRequest.Status.Phase).To(
			Equal(incidentv1alpha1.ValidationPhaseRunning),
			"the first ValidationRequest %s runs until its runner resource ends: %s",
			validationRequestName,
			describeRequest(validationRequest),
		)
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: Certification is created for the NVCRE tests with correct node and category membership
	It("creates one resource of the test runner with the template and the nodes of the request", func(ctx SpecContext) {
		var resources []unstructured.Unstructured

		Eventually(ctx, func(g Gomega) {
			var err error

			resources, err = runnerResources(ctx, validationRequestName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(resources).To(HaveLen(1))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		resource := &resources[0]

		nodeNames, _, err := unstructured.NestedStringSlice(resource.Object, "spec", "target", "nodeNames")
		Expect(err).NotTo(HaveOccurred())
		Expect(nodeNames).To(ConsistOf(targetNodeNames), "the %s %s tests both nodes", runnerGVK.Kind, resource.GetName())

		categories, _, err := unstructured.NestedSlice(resource.Object, "spec", "categories")
		Expect(err).NotTo(HaveOccurred())
		Expect(categories).To(
			Equal(runnerCategories()),
			"the %s %s has the categories of the template",
			runnerGVK.Kind,
			resource.GetName(),
		)

		Expect(completeRunnerResource(ctx, resource.GetName(), runnerSucceeded)).To(Succeed())
	})

	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest reaches Succeeded
	It("succeeds when each test passes on each node", func(ctx SpecContext) {
		validationRequest := waitForPhase(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded)
		Expect(validationRequest.Status.CompletionTime).NotTo(BeNil())

		for _, nodeName := range targetNodeNames {
			for _, test := range []string{smokeTestName, runnerTestName} {
				Expect(validationRequest.Status.Results).To(
					ContainElement(And(
						HaveField("Target", nodeName),
						HaveField("Test", test),
						HaveField("Outcome", incidentv1alpha1.ValidationOutcomePassed),
					)),
					"the result of %s on %s",
					test,
					nodeName,
				)
			}
		}
	})
})
