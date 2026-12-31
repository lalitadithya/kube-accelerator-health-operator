package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// stateLabelStop is a stop rule that reads a label that the quarantine sets on the node.
const stateLabelStop = `"example.com/state" in node.metadata.labels && ` +
	`node.metadata.labels["example.com/state"] == "quarantined"`

// gpusAndNIC returns the entry of two GPUs and a NIC, with two reasons on one GPU, as the incident service writes it.
func gpusAndNIC(string) incidentv1alpha1.IncidentEntry {
	entry := gpuEntry("GPU-2", "GPU-0", "GPU-0")
	entry.Impact[2].Reason = "GpuThermalViolation"

	nicImpact := incidentv1alpha1.Impact{
		Entity:   "nic/mlx5_0",
		Reason:   "NicLinkDown",
		Agent:    agent,
		Revision: 1,
	}
	entry.Impact = append([]incidentv1alpha1.Impact{nicImpact}, entry.Impact...)

	return entry
}

// gpuAndNICKinds returns the GPU kind of gpuKinds and a NIC kind of a device plugin.
func gpuAndNICKinds() incidentv1alpha1.DeviceKinds {
	kinds := gpuKinds()
	kinds["nic"] = incidentv1alpha1.DeviceKind{
		Devices: []incidentv1alpha1.DeviceSource{{ResourceNames: []string{"example.com/nic"}}},
	}

	return kinds
}

var _ = Describe("The plan of a drain", func() {
	// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/built-in scoped action
	It("records each device of a partial drain of two GPUs and a NIC once, in the order of kind and match",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			createPod(ctx, createNamespace(ctx), "app", node.Name, onGPU("GPU-0"))
			createIncident(ctx, node.Name, gpusAndNIC(node.Name))
			quarantine(ctx, node)

			Expect(startDrain(ctx, newDrainer(ctx, gpuAndNICKinds()), node.Name).Devices).To(Equal(
				[]incidentv1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-2"), {Kind: "nic", Match: "mlx5_0"}},
			))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the pods of gpu GPU-0, gpu GPU-2, nic mlx5_0",
			))
		})

	It("is recorded with Failed, and moves no pod until the entries change, for a NIC that the node-agent does not record",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, incidentv1alpha1.IncidentEntry{
				Type: incidentv1alpha1.IncidentTypeDeviceFailed,
				Impact: []incidentv1alpha1.Impact{
					{
						Entity:   "nic/eth0",
						Reason:   "NicLinkDown",
						Agent:    agent,
						Revision: 1,
					},
					gpuImpact("GPU-def"),
				},
			})
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			_, err := reconcileOnce(ctx, reconciler, node.Name)
			Expect(err).To(MatchError(ContainSubstring("the node-agent records no device of the kind nic")))
			Expect(drainPlan(ctx, node.Name).Devices).To(
				ContainElement(incidentv1alpha1.EntitySelector{Kind: "nic", Match: "eth0"}),
				"the reconcile records the plan",
			)
			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonFailed,
					"Cannot drain: the node-agent records no device of the kind nic",
				),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation),
			))

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				_, err := reconcileOnce(ctx, reconciler, node.Name)
				Expect(err).To(MatchError(ContainSubstring("failed to drain node " + node.Name)))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).
				To(Equal(recorded), "a reconcile that fails again writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no pod moves")

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeEntry(node.Name))
			})
			catchUp(ctx, node.Name)

			Expect(startDrain(ctx, reconciler, node.Name).Devices).To(BeEmpty())
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the reconcile that plans also moves the pods")
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict/stop rule set on the state label, with failed writes
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule match gives a stop
	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/AllNodeRules_Accepted
	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_ValidStopLoads
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoneMatch
	// NVSentinel: tests/node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet
	// NVSentinel: tests/node_drainer_rule_sets_test.go: TestNodeDrainerStopRuleSet: a node that fault-quarantine labels is drain-stopped and keeps its pods
	It("writes nothing, and moves no pod, when a stop rule set matches the Node",
		func(ctx SpecContext) {
			createPolicy(
				ctx,
				stopRule("stop", 10, nodeMatch(stateLabelStop)),
				drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
			)
			node := createNode(ctx, map[string]string{"example.com/state": "quarantined"})
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 3 {
				Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a stopped drain writes nothing")
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
			Expect(drainStatus(ctx, node.Name)).To(BeNil())
		})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/evaluation error does not decide
	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_EvaluationErrorDoesNotDrain
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule error gives an error
	It("fails with the error in Drained, records no plan and moves no pod when a rule set cannot be evaluated, and "+
		"plans again in a later reconcile",
		func(ctx SpecContext) {
			createPolicy(
				ctx,
				stopRule("broken", 10, nodeMatch(`node.metadata.labels["pool"] == "quarantine-only"`)),
				drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
			)
			node := createNode(ctx, map[string]string{"other": "value"})
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			for range 2 {
				_, err := reconcileOnce(ctx, reconciler, node.Name)
				Expect(err).To(MatchError(ContainSubstring("failed to plan the drain: failed to find the drain " +
					"policy of the entry: failed to evaluate the drain rules")))
			}

			Expect(drainStatus(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, "Cannot plan the drain: "),
				HaveField("Message", ContainSubstring("failed to evaluate the drain rules")),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation),
			))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())

			labelled := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), labelled)).To(Succeed())
			labelled.Labels["pool"] = "training"
			Expect(env.Client.Update(ctx, labelled)).To(Succeed())

			mustReconcile(ctx, reconciler, node.Name)
			Expect(drainPlan(ctx, node.Name)).To(Equal(evictPlan(incidentv1alpha1.IncidentTypeNodeFailed)))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the reconcile of the plan also runs it")
		})

	It("keeps Drained at the generation of its stored plan after a plan error of a new generation, and plans the new "+
		"generation after the fix",
		func(ctx SpecContext) {
			createPolicy(ctx, namedDrainRule(
				"pool",
				nodeMatch(`node.metadata.labels["pool"] == "gpu"`),
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			node := createNode(ctx, map[string]string{"pool": "gpu"})
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)
			mustReconcile(ctx, reconciler, node.Name)
			drained := getIncident(ctx, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))

			updateNode(ctx, node.Name, func(node *corev1.Node) { delete(node.Labels, "pool") })
			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Revision = 2
			})
			catchUp(ctx, node.Name)

			_, err := reconcileOnce(ctx, reconciler, node.Name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the drain")))

			failed := getIncident(ctx, node.Name)
			Expect(failed.Generation).To(BeNumerically(">", drained.Generation))
			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Cannot plan the drain: "),
				HaveField("ObservedGeneration", drained.Generation),
			), "the condition keeps the generation of the stored plan")
			Expect(failed.Status.Drain).To(Equal(drained.Status.Drain), "the plan stays")

			updateNode(ctx, node.Name, func(node *corev1.Node) { node.Labels["pool"] = "gpu" })
			mustReconcile(ctx, reconciler, node.Name)

			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""),
				HaveField("ObservedGeneration", failed.Generation),
			))
			Expect(drainPlan(ctx, node.Name)).To(HaveField("Revision", int32(2)))
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DrainDecision_LabelChangeKeepsMethod
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded decision is kept
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithNodeRule_Accepted
	It("holds until Drained is Succeeded, also when the Node starts to match another rule set", func(ctx SpecContext) {
		createPolicy(
			ctx,
			stopRule("stop", 10, nodeMatch(`"hold" in node.metadata.labels`)),
			drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
		)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, nil)

		planned := planOnce(ctx, reconciler, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())

		node.Labels["hold"] = "yes"
		Expect(env.Client.Update(ctx, node)).To(Succeed())

		Expect(mustReconcile(ctx, reconciler, node.Name)).To(
			deadlineResult(evictionTimeout),
			"the drain waits for the evicted pod until its deletion time",
		)
		Expect(drainPlan(ctx, node.Name)).To(Equal(planned))

		endPod(ctx, namespace, "app")

		Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
			"Drained the node",
		))
		Expect(drainPlan(ctx, node.Name)).To(HaveField(
			"PodPolicies",
			ConsistOf(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
		))
	})
})
