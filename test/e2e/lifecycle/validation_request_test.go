//go:build e2e

package lifecycle

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The labels of the new nodes of the specs. The NewNode rule of newNodePolicy reads them.
const (
	// newNodeLabel marks a new node to validate, as the label new-node-validation-test of NVSentinel.
	newNodeLabel = framework.TestLabelPrefix + "new-node-validation-test"

	// quarantinedLabel stands for the quarantine annotation of NVSentinel, which fails the readiness criterion.
	quarantinedLabel = framework.TestLabelPrefix + "quarantined"
)

// newNodePolicy returns newNodeValidation of the Tilt values of NVSentinel: e2e-smoke-test on new cordoned nodes.
func newNodePolicy() *v1alpha1.LifecyclePolicy {
	return &v1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-new-nodes"},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: []v1alpha1.LifecycleRule{{
			Name:    "targeted-for-new-node-validation-test",
			Trigger: v1alpha1.LifecycleTriggerNewNode,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{
				{Kind: v1alpha1.RuleKindNode, Expression: fmt.Sprintf(
					"'%[1]s' in node.metadata.labels && node.metadata.labels['%[1]s'] == 'true'", newNodeLabel)},
				{Kind: v1alpha1.RuleKindNode, Expression: "has(node.spec.unschedulable) && node.spec.unschedulable"},
			}},
			Tests:          []v1alpha1.ValidationTestReference{{Name: smokeTestName}},
			BatchPeriod:    &metav1.Duration{Duration: 5 * time.Second},
			SchedulingGate: &v1alpha1.SchedulingGate{Cordon: true},
			ReadinessCriteria: []v1alpha1.ReadinessCriterion{{
				Name:       "not-under-quarantine",
				Expression: fmt.Sprintf("!('%s' in node.metadata.labels)", quarantinedLabel),
			}},
		}}},
	}
}

// createNewNodes creates count cordoned KWOK nodes with newNodeLabel and quarantinedLabel, and returns their names.
func createNewNodes(ctx context.Context, count int) []string {
	GinkgoHelper()

	var names []string

	for i := range count {
		name := fmt.Sprintf("e2e-new-node-%d", i)
		Expect(f.DeleteNode(ctx, name)).To(Succeed())

		Expect(f.CreateKWOKNode(ctx, name, func(node *corev1.Node) {
			node.Labels[newNodeLabel] = "true"
			node.Labels[quarantinedLabel] = "true"
			node.Spec.Unschedulable = true
		})).To(Succeed())

		DeferCleanup(func(ctx context.Context) {
			Expect(f.DeleteNode(ctx, name)).To(Succeed())
		})
		DeferCleanup(func(ctx context.Context) {
			Expect(f.CleanupNode(ctx, name)).To(Succeed())
		})

		Expect(f.WaitForNodeReady(ctx, name)).To(Succeed())
		names = append(names, name)
	}

	return names
}

// requestsOfNodes returns the ValidationRequests that target one of the nodes or more.
func requestsOfNodes(ctx context.Context, nodes []string) ([]v1alpha1.ValidationRequest, error) {
	list := &v1alpha1.ValidationRequestList{}
	if err := f.Client.List(ctx, list); err != nil {
		return nil, fmt.Errorf("list the ValidationRequests: %w", err)
	}

	var found []v1alpha1.ValidationRequest

	for _, request := range list.Items {
		if slices.ContainsFunc(request.TargetNodeNames(), func(node string) bool { return slices.Contains(nodes, node) }) {
			found = append(found, request)
		}
	}

	return found, nil
}

var _ = Describe("A ValidationRequest", Ordered, func() {
	var (
		nodes   []string
		request string
		waiting string
	)

	BeforeAll(func(ctx SpecContext) {
		installCRD(ctx, runnerGVK, runnerResource)
		allowLifecycle(ctx, runnerGVK, runnerResource)

		nodes = f.SelectNodes(ctx, framework.Real, 2)

		f.UsePolicies(ctx, []string{framework.Lifecycle}, smokeTest(), runnerTest())

		request = createValidationRequest(ctx, nodes, smokeTestName, runnerTestName)
	})

	// NVSentinel: validation_request_test.go: TestValidationController: Nodes have active-validation-request and validation-session annotations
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

	// NVSentinel: validation_request_test.go: TestValidationController: Certification is created for the NVCRE tests with correct node and category membership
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

	// NVSentinel: validation_request_test.go: TestValidationController: ValidationRequest reaches Succeeded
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

	// NVSentinel: validation_request_test.go: TestValidationController: ValidationRequest has 3 test groups with correct node group membership
	It("runs each test on each node in a test group of its own", func(ctx SpecContext) {
		vr, err := getValidationRequest(ctx, request)
		Expect(err).NotTo(HaveOccurred())
		Expect(vr.Status.TestGroups).To(HaveLen(4), describeRequest(vr))

		nodesOfTest := map[string][]string{}

		for _, group := range vr.Status.TestGroups {
			Expect(group.Tests).To(HaveLen(1), "the test group %s runs one test", group.Name)
			Expect(group.Nodes).To(HaveLen(1), "the test group %s tests one node", group.Name)
			Expect(group.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded), "the test group %s", group.Name)

			nodesOfTest[group.Tests[0]] = append(nodesOfTest[group.Tests[0]], group.Nodes...)
		}

		Expect(nodesOfTest).To(HaveLen(2))
		Expect(nodesOfTest[smokeTestName]).To(ConsistOf(nodes))
		Expect(nodesOfTest[runnerTestName]).To(ConsistOf(nodes))
	})

	// NVSentinel: validation_request_test.go: TestValidationController: Nodes are uncordoned and annotations and labels are removed
	It("releases its nodes when it ends", func(ctx SpecContext) {
		vr := waitForPhase(ctx, waiting, v1alpha1.ValidationPhaseSucceeded)
		Expect(vr.Status.Results).To(ConsistOf(And(HaveField("Target", nodes[0]), HaveField("Test", smokeTestName),
			HaveField("Outcome", v1alpha1.ValidationOutcomePassed))))
	})
})

var _ = Describe("The validation of new nodes", Ordered, func() {
	var (
		nodes   []string
		request string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, []string{framework.Lifecycle}, smokeTest(), newNodePolicy())

		nodes = createNewNodes(ctx, 2)
	})

	// NVSentinel: validation_request_test.go: TestValidationController: ValidationRequest is automatically created for the new nodes
	PIt("creates one ValidationRequest for the new nodes of a batch", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			requests, err := requestsOfNodes(ctx, nodes)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(requests).To(HaveLen(1), "one request validates the batch of new nodes")
			g.Expect(requests[0].TargetNodeNames()).To(ConsistOf(nodes))
			g.Expect(requests[0].Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerNewNode))
			g.Expect(requests[0].Spec.Tests).To(ConsistOf(smokeTestName))

			request = requests[0].Name
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: validation_request_test.go: TestValidationController: Nodes are blocked in validation-pending by the quarantine annotation
	PIt("starts no test until the nodes meet the readiness criteria", func(ctx SpecContext) {
		Consistently(ctx, func(g Gomega) {
			vr, err := getValidationRequest(ctx, request)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(vr.Status.Phase).To(BeElementOf(v1alpha1.ValidationPhase(""), v1alpha1.ValidationPhasePending))
			g.Expect(vr.Status.TestGroups).To(HaveEach(HaveField("Attempts", BeEmpty())))
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())

		for _, node := range nodes {
			Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) { delete(n.Labels, quarantinedLabel) })).To(Succeed())
		}

		waitForPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)
	})

	// NVSentinel: validation_request_test.go: TestValidationController: Nodes are uncordoned and annotations and labels are removed
	PIt("uncordons the nodes that pass", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			for _, node := range nodes {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeFalse(), "the node %s is cordoned", node)
			}
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})
})
