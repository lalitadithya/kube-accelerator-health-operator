package newnode

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// readyLabel is the label that the readiness criterion of the specs reads.
const readyLabel = "example.com/ready"

// wakeTimeout is shorter than readiness.RecheckPeriod, so only an event can remove a gate taint in this time.
const wakeTimeout = 10 * time.Second

// otherTaint has the key of the gate taint and another effect, so it is no gate taint.
var otherTaint = corev1.Taint{Key: gate.Key, Effect: corev1.TaintEffectNoExecute}

var _ = Describe("The gate reconciler", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate releases the cordon, removes configured taints, remove cordon-by labels, and add uncordoned-by labels
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate leaves taints non-matching taints
	It("removes only the gate taint after the request succeeds, and sets NewNodeValidated True", func(ctx SpecContext) {
		spec := specName()
		createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
		startReconciler(ctx, 0, interceptor.Funcs{})
		startGateReconciler(ctx, nil)

		node := newNode(spec, "node", nil)
		node.Spec.Taints = append(node.Spec.Taints, otherTaint)
		Expect(env.Client.Create(ctx, node)).To(Succeed())

		validationRequest := expectValidationRequest(ctx, node)
		endValidationRequest(
			ctx,
			validationRequest,
			incidentv1alpha1.ValidationPhaseSucceeded,
			testResult(node, incidentv1alpha1.ValidationOutcomePassed),
		)

		expectResult(
			ctx,
			node,
			corev1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
			"Request "+validationRequest.Name+": the tests passed, and the gate taint is removed",
		)
		Expect(gateOf(ctx, Default, node.Name)).To(BeEmpty())
		Expect(nodeOf(ctx, node).Spec.Taints).To(ContainElement(otherTaint), "a taint that is no gate taint stays")
	})

	It("names in NewNodeValidated the tests that a request that succeeded skipped", func(ctx SpecContext) {
		spec := specName()
		createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
		startReconciler(ctx, 0, interceptor.Funcs{})
		startGateReconciler(ctx, nil)

		node := newNode(spec, "node", nil)
		Expect(env.Client.Create(ctx, node)).To(Succeed())

		validationRequest := expectValidationRequest(ctx, node)
		Eventually(ctx, func(g Gomega) {
			current := &incidentv1alpha1.ValidationRequest{}
			g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(validationRequest), current)).To(Succeed())
			current.Status.Phase = incidentv1alpha1.ValidationPhaseSucceeded
			current.Status.Skipped = &incidentv1alpha1.SkippedStatus{Tests: []string{dcgmTest}}
			g.Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
		}).
			WithTimeout(timeout).
			Should(Succeed())

		expectResult(
			ctx,
			node,
			corev1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
			"Request "+validationRequest.Name+": the tests passed, the request skipped the tests "+dcgmTest+
				", and the gate taint is removed",
		)
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate leaves the cordon and taints after failure
	It("keeps the gate taints of the nodes of a failed request, and names the tests that each node failed",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, period, interceptor.Funcs{})
			startGateReconciler(ctx, nil)

			failed := createNode(ctx, spec, "failed", nil)
			passed := createNode(ctx, spec, "passed", nil)

			validationRequest := expectValidationRequest(ctx, failed, passed)
			endValidationRequest(
				ctx,
				validationRequest,
				incidentv1alpha1.ValidationPhaseFailed,
				testResult(failed, incidentv1alpha1.ValidationOutcomeFailed),
				testResult(passed, incidentv1alpha1.ValidationOutcomePassed),
			)

			expectResult(
				ctx,
				failed,
				corev1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"Request "+validationRequest.Name+": failed tests: "+dcgmTest,
			)
			expectResult(
				ctx,
				passed,
				corev1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"Request "+validationRequest.Name+": the ValidationRequest failed on other nodes",
			)
			Expect(gateOf(ctx, Default, failed.Name)).To(ConsistOf(gate))
			Expect(gateOf(ctx, Default, passed.Name)).To(ConsistOf(gate))
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate when the last request is deleted while the node fails readiness
	It("keeps the gate taint of a node whose request someone deletes, and sets NewNodeValidated False",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, 0, interceptor.Funcs{})
			startGateReconciler(ctx, nil)

			node := createNode(ctx, spec, "node", nil)
			validationRequest := expectValidationRequest(ctx, node)
			expectCondition(ctx, node, validationRequest)

			Expect(env.Client.Delete(ctx, validationRequest)).To(Succeed())

			expectResult(
				ctx,
				node,
				corev1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"Request "+validationRequest.Name+": the ValidationRequest is gone",
			)
			Expect(gateOf(ctx, Default, node.Name)).To(ConsistOf(gate))
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate does not release the scheduling gate on a node with no session entries for this request
	It("follows only the request of the Node with its UID, not the request of an earlier Node with its name",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, 0, interceptor.Funcs{})
			startGateReconciler(ctx, nil)

			node := createNode(ctx, spec, "node", nil)
			first := expectValidationRequest(ctx, node)
			expectCondition(ctx, node, first)

			again := recreateNode(ctx, node)

			var second *incidentv1alpha1.ValidationRequest

			Eventually(ctx, func(g Gomega) {
				for _, validationRequest := range validationRequestsOf(ctx, g, node.Name) {
					if validationRequest.Name != first.Name {
						second = &validationRequest
					}
				}

				g.Expect(second).NotTo(BeNil())
			}).
				WithTimeout(timeout).
				Should(Succeed())

			expectCondition(ctx, again, second)
			endValidationRequest(
				ctx,
				first,
				incidentv1alpha1.ValidationPhaseSucceeded,
				testResult(node, incidentv1alpha1.ValidationOutcomePassed),
			)

			Consistently(ctx, func(g Gomega) {
				g.Expect(gateOf(ctx, g, again.Name)).To(ConsistOf(gate))
			}).
				WithTimeout(quiet).
				Should(Succeed())

			endValidationRequest(
				ctx,
				second,
				incidentv1alpha1.ValidationPhaseSucceeded,
				testResult(again, incidentv1alpha1.ValidationOutcomePassed),
			)

			expectResult(
				ctx,
				again,
				corev1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Request "+second.Name+": the tests passed, and the gate taint is removed",
			)
			Expect(gateOf(ctx, Default, again.Name)).To(BeEmpty())
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check evaluates every configured criterion at release, not only the quarantine annotation
	It("waits for a readiness criterion that fails after the tests pass, names it, and removes the gate when it passes",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, 0, interceptor.Funcs{})

			criterion := incidentv1alpha1.ReadinessCriterion{
				Name:       "test-criterion",
				Expression: "'" + readyLabel + "' in node.metadata.labels",
			}
			startGateReconciler(ctx, loadCriteria(criterion))

			node := createNode(ctx, spec, "node", map[string]string{readyLabel: "true"})
			validationRequest := expectValidationRequest(ctx, node)

			updateNode(ctx, node.Name, func(current *corev1.Node) { delete(current.Labels, readyLabel) })
			endValidationRequest(
				ctx,
				validationRequest,
				incidentv1alpha1.ValidationPhaseSucceeded,
				testResult(node, incidentv1alpha1.ValidationOutcomePassed),
			)

			expectResult(
				ctx,
				node,
				corev1.ConditionUnknown,
				incidentv1alpha1.ReasonInProgress,
				"Request "+validationRequest.Name+": the tests passed; waiting for the readiness criterion test-criterion",
			)
			Expect(gateOf(ctx, Default, node.Name)).To(ConsistOf(gate))

			updateNode(ctx, node.Name, func(current *corev1.Node) { current.Labels[readyLabel] = "true" })

			Eventually(ctx, func(g Gomega) {
				g.Expect(gateOf(ctx, g, node.Name)).To(BeEmpty())
				g.Expect(conditionOf(ctx, g, node.Name)).To(HaveField("Status", corev1.ConditionTrue))
			}).
				WithTimeout(wakeTimeout).
				Should(Succeed(), "the update of the Node wakes the reconciler")
		})

	It("shows the error of a readiness criterion that cannot be evaluated in NewNodeValidated, and removes the gate "+
		"when the criterion passes",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, 0, interceptor.Funcs{})

			criterion := incidentv1alpha1.ReadinessCriterion{
				Name:       "ready-label",
				Expression: `node.metadata.labels["` + readyLabel + `"] == "true"`,
			}
			startGateReconciler(ctx, loadCriteria(criterion))

			node := createNode(ctx, spec, "node", nil)
			validationRequest := expectValidationRequest(ctx, node)
			endValidationRequest(
				ctx,
				validationRequest,
				incidentv1alpha1.ValidationPhaseSucceeded,
				testResult(node, incidentv1alpha1.ValidationOutcomePassed),
			)

			Eventually(ctx, func(g Gomega) {
				g.Expect(conditionOf(ctx, g, node.Name)).To(And(
					HaveField("Status", corev1.ConditionUnknown),
					HaveField("Reason", incidentv1alpha1.ReasonInProgress),
					HaveField("Message", And(
						HavePrefix("Request "+validationRequest.Name+": failed to apply the removal of the gate taint: "),
						ContainSubstring("failed to evaluate the criterion ready-label"),
					)),
				))
			}).
				WithTimeout(timeout).
				Should(Succeed(), "the condition shows the error, and keeps the name of the request")
			Expect(gateOf(ctx, Default, node.Name)).To(ConsistOf(gate))

			updateNode(ctx, node.Name, func(current *corev1.Node) { current.Labels[readyLabel] = "true" })

			Eventually(ctx, func(g Gomega) {
				g.Expect(gateOf(ctx, g, node.Name)).To(BeEmpty())
				g.Expect(conditionOf(ctx, g, node.Name)).To(HaveField("Status", corev1.ConditionTrue))
			}).
				WithTimeout(wakeTimeout).
				Should(Succeed(), "the update of the Node wakes the reconciler")
		})

	It("removes the gate taint one time for each request, so a gate taint that someone adds again stays",
		func(ctx SpecContext) {
			spec := specName()
			createPolicy(ctx, spec, newNodeRule(spec, "new-nodes", dcgmTest))
			startReconciler(ctx, 0, interceptor.Funcs{})
			startGateReconciler(ctx, nil)

			node := createNode(ctx, spec, "node", nil)
			validationRequest := expectValidationRequest(ctx, node)
			endValidationRequest(
				ctx,
				validationRequest,
				incidentv1alpha1.ValidationPhaseSucceeded,
				testResult(node, incidentv1alpha1.ValidationOutcomePassed),
			)

			Eventually(ctx, func(g Gomega) {
				g.Expect(gateOf(ctx, g, node.Name)).To(BeEmpty())
				g.Expect(conditionOf(ctx, g, node.Name)).To(HaveField("Status", corev1.ConditionTrue))
			}).
				WithTimeout(timeout).
				Should(Succeed())

			updateNode(ctx, node.Name, func(current *corev1.Node) {
				current.Spec.Taints = append(current.Spec.Taints, gate)
			})

			Consistently(ctx, func(g Gomega) {
				g.Expect(gateOf(ctx, g, node.Name)).To(ConsistOf(gate))
				g.Expect(conditionOf(ctx, g, node.Name)).To(HaveField("Status", corev1.ConditionTrue))
				g.Expect(validationRequestsOf(ctx, g, node.Name)).To(HaveLen(1))
			}).
				WithTimeout(quiet).
				Should(Succeed())
		})
})

// expectResult waits until the Node has NewNodeValidated with the status, the reason and the message.
func expectResult(ctx context.Context, node *corev1.Node, status corev1.ConditionStatus, reason, message string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		g.Expect(conditionOf(ctx, g, node.Name)).To(And(
			HaveField("Status", status),
			HaveField("Reason", reason),
			HaveField("Message", message),
		))
	}).
		WithTimeout(timeout).
		Should(Succeed())
}

// nodeOf reads the Node of node from the API server.
func nodeOf(ctx context.Context, node *corev1.Node) *corev1.Node {
	GinkgoHelper()

	current := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())

	return current
}
