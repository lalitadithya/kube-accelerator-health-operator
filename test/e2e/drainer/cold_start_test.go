//go:build e2e

package drainer

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: cold_start_test.go: TestNodeDrainerColdStart
var _ = Describe("A drainer that starts", Ordered, func() {
	// prefix starts the name of the namespace of the pods. The pod policy selects the namespace with the pattern
	// `<prefix>-*`.
	const prefix = "e2e-cold-start"

	var node, namespace string

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix, nil)
		f.UsePolicies(ctx, policyControllers, quarantinePolicy(nil),
			drainPolicy(drainRule(podPolicy(v1alpha1.DrainModeEvict, prefix+"-*"))))

		node = selectNode(ctx, framework.KWOK)
	})

	// NVSentinel: cold_start_test.go: TestNodeDrainerColdStart: ND processes missed event via cold-start query
	// The informer of the drainer lists each Incident when the drainer starts. This replaces the cold-start query of
	// MongoDB. The resume token of the change stream has no counterpart, so the spec does not delete it.
	It("drains the node of a failure that came while the drainer did not run", func(ctx SpecContext) {
		By("Step 1: the pods of the node run")
		pods := f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{})
		f.WaitForPodsRunning(ctx, namespace, pods)

		By("Step 2: the drainer stops")
		replicas, err := f.ScaleController(ctx, framework.Drainer, 0)
		if replicas > 0 {
			DeferCleanup(func(ctx context.Context) {
				_, err := f.ScaleController(ctx, framework.Drainer, replicas)
				Expect(err).NotTo(HaveOccurred())
			})
		}

		Expect(err).NotTo(HaveOccurred())

		By("Step 3: the quarantine stage quarantines the node for a failure")
		f.Report(ctx, framework.NewIncident(node))
		f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeTrue())

		incident, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Spec.Incidents).To(ContainElement(HaveField("Impact",
			ContainElement(HaveField("Reasons", ContainElement(framework.DefaultReason))))))

		By("Step 5: the node has no drain while the drainer does not run")
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(BeNil())
		expectPodsRunning(ctx, namespace, pods...)

		By("Step 6: the drainer starts")
		_, err = f.ScaleController(ctx, framework.Drainer, replicas)
		Expect(err).NotTo(HaveOccurred())

		By("Step 7: the drainer drains the node for the failure")
		f.WaitForPodsDeleted(ctx, namespace, pods)
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		incident, err = f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Spec.Incidents).To(ContainElement(HaveField("Impact",
			ContainElement(HaveField("Reasons", ContainElement(framework.DefaultReason))))))
	})
})
