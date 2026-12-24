package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// stateLabelStop is a stop rule that reads a label that the quarantine sets on the node.
const stateLabelStop = `"example.com/state" in node.metadata.labels && ` +
	`node.metadata.labels["example.com/state"] == "quarantined"`

// rebootEntry returns the node entry of a GPU impact whose first step is a reboot, as the incident service writes it.
func rebootEntry(nodeName string) incidentv1alpha1.IncidentEntry {
	entry := nodeEntry(nodeName)
	entry.Impact[0].Reason = gpuReason

	return entry
}

// gpusAndNIC returns the entry of two GPUs and a NIC, with two reasons on one GPU, as the incident service writes it.
func gpusAndNIC(string) incidentv1alpha1.IncidentEntry {
	entry := gpuEntry("GPU-2", "GPU-0", "GPU-0")
	entry.Impact[2].Reason = "GpuThermalViolation"

	nicImpact := incidentv1alpha1.Impact{
		Entity: "nic/mlx5_0",
		Reason: "NicLinkDown",
		Agent:  agent,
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
	DescribeTable("records the devices of a partial drain, and none for a drain of the whole node",
		func(
			ctx SpecContext,
			kinds incidentv1alpha1.DeviceKinds,
			entryOf func(nodeName string) incidentv1alpha1.IncidentEntry,
			want []incidentv1alpha1.EntitySelector,
			message string,
		) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			createPod(ctx, createNamespace(ctx), "app", node.Name, onGPU("GPU-0"))
			createIncident(ctx, node.Name, entryOf(node.Name))
			quarantine(ctx, node)

			Expect(startDrain(ctx, newDrainer(ctx, kinds), node.Name).Devices).To(Equal(want))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, message))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/other recommended action drains the full node
		Entry(
			"the failure of a GPU whose recovery starts with a reboot drains the whole node",
			gpuKinds(),
			rebootEntry,
			[]incidentv1alpha1.EntitySelector(nil),
			"Draining the node",
		),
		Entry(
			"the failure of two GPUs and a NIC records each device once, in the order of kind and match",
			gpuAndNICKinds(),
			gpusAndNIC,
			[]incidentv1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-2"), {Kind: "nic", Match: "mlx5_0"}},
			"Draining the pods of gpu GPU-0, gpu GPU-2, nic mlx5_0",
		),
	)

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
						Entity: "nic/eth0",
						Reason: "NicLinkDown",
						Agent:  agent,
					},
					gpuImpact("GPU-def"),
				},
			})
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			_, err := pass(ctx, reconciler, node.Name)
			Expect(err).To(MatchError(ContainSubstring("the node-agent records no device of the kind nic")))
			Expect(drainPlan(ctx, node.Name).Devices).To(
				ContainElement(incidentv1alpha1.EntitySelector{Kind: "nic", Match: "eth0"}),
				"the pass records the plan",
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
				_, err := pass(ctx, reconciler, node.Name)
				Expect(err).To(MatchError(ContainSubstring("failed to drain node " + node.Name)))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a pass that fails again writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no pod moves")

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeEntry(node.Name))
			})
			catchUp(ctx, node.Name)

			Expect(startDrain(ctx, reconciler, node.Name).Devices).To(BeEmpty())
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the pass that plans also moves the pods")
		})

	DescribeTable("writes nothing, and moves no pod, when no rule turns the drain on",
		func(ctx SpecContext, rules []incidentv1alpha1.PipelineRule, labels map[string]string) {
			createPolicy(ctx, rules...)
			node := createNode(ctx, labels)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 3 {
				Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a stopped drain writes nothing")
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
			Expect(drainSection(ctx, node.Name)).To(BeNil())
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict/stop rule set on the state label, with failed writes
		// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope
		// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule match gives a stop
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/AllNodeRules_Accepted
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_ValidStopLoads
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/AnyAndStop_Accepted
		Entry(
			"a stop rule set matches the Node",
			[]incidentv1alpha1.PipelineRule{
				stopRule("stop", 10, nodeMatch(stateLabelStop)),
				drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
			},
			map[string]string{"example.com/state": "quarantined"},
		),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/EmptyList_Loads
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/OnlyDisabledMatch
		Entry(
			"no rule with a drain section matches the entry",
			[]incidentv1alpha1.PipelineRule{
				namedDrainRule(
					"gpus",
					incidentMatch("incident.type == 'DeviceFailed'"),
					incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
				),
			},
			map[string]string(nil),
		),
	)

	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_MatchDoesNotDrain/later event drains after the node stops matching
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/no match continues to the drain
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/MissedRuleSet_NextOneWins
	It("drains the node when it no longer matches the stop rule set", func(ctx SpecContext) {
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

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(BeNil())

		node.Labels["example.com/state"] = "healthy"
		Expect(env.Client.Update(ctx, node)).To(Succeed())

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, reconciler, node.Name)
			g.Expect(drainSection(ctx, node.Name)).NotTo(BeNil())
		}).
			WithContext(ctx).
			WithTimeout(5 * time.Second).
			Should(Succeed())
		Expect(drainPlan(ctx, node.Name)).To(HaveField(
			"Policies",
			ConsistOf(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
		))
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/evaluation error does not decide
	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_EvaluationErrorDoesNotDrain
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule error gives an error
	It("fails with the error in Drained, records no plan and moves no pod when a rule set cannot be evaluated, and "+
		"plans again in a later pass",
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
				_, err := pass(ctx, reconciler, node.Name)
				Expect(err).To(MatchError(ContainSubstring("failed to plan the drain: failed to find the drain " +
					"section of the entry: failed to evaluate the drain rules")))
			}

			Expect(drainSection(ctx, node.Name)).To(BeNil())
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

			mustPass(ctx, reconciler, node.Name)
			Expect(drainPlan(ctx, node.Name)).To(Equal(evictPlan(incidentv1alpha1.IncidentTypeNodeFailed)))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the pass of the plan also runs it")
		})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/healthy event does not stop
	// NVSentinel: node-drainer/pkg/evaluator/entity_scope_test.go: TestEvaluateEventWithDatabase_HealthyEvent_DoesNotDrain
	It("is not made, and writes nothing, for an Incident whose impacts were resolved before the drain started",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)

			resolved := gpuEntry("GPU-0")
			resolved.Impact[0].Resolved = true
			createIncident(ctx, node.Name, resolved)
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(drainSection(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAll_ReturnsErrStopWithHealthEventRule
	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAny_ReturnsErrStopWithHealthEventRule
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithHealthEventRule_Rejected
	It("comes from a rule that reads the entry of the plan", func(ctx SpecContext) {
		createPolicy(ctx, namedDrainRule(
			"gpus",
			incidentMatch("incident.type == 'DeviceFailed'"),
			incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
		))
		node := createNode(ctx, nil)
		createPod(ctx, createNamespace(ctx), "app", node.Name, onGPU("GPU-0"))
		createIncident(ctx, node.Name, gpuEntry("GPU-0"))
		quarantine(ctx, node)

		Expect(startDrain(ctx, newDrainer(ctx, gpuKinds()), node.Name).Policies).To(
			ConsistOf(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
		)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"Draining the pods of gpu GPU-0",
		))
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DrainDecision_LabelChangeKeepsMethod
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded decision is kept
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithNodeRule_Accepted
	It("holds until the drain ends, also when the Node starts to match another rule set", func(ctx SpecContext) {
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

		Expect(mustPass(ctx, reconciler, node.Name)).To(
			deadlineResult(evictionTimeout),
			"the drain waits for the evicted pod until its deletion time",
		)
		Expect(drainPlan(ctx, node.Name)).To(Equal(planned))

		endPod(ctx, namespace, "app")

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
			"Drained the node",
		))
		Expect(drainPlan(ctx, node.Name)).To(HaveField(
			"Policies",
			ConsistOf(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}),
		))
	})
})

var _ = Describe("The drain sections of the PipelinePolicies", func() {
	DescribeTable("stop the start of the drainer when a rule cannot apply, and name the policy and the rule",
		func(ctx SpecContext, policy incidentv1alpha1.PodPolicy, want string) {
			name := createPolicy(ctx, stopRule("ok", 0, nodeMatch("true")), drainRule(policy))

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			err = evaluator.CompileSections(ctx, policies, nil)
			Expect(err).To(MatchError(ContainSubstring("rule " + incidentv1alpha1.RuleName(name, "drain"))))
			Expect(err).To(MatchError(ContainSubstring(want)))
			Expect(err).NotTo(MatchError(ContainSubstring(incidentv1alpha1.RuleName(name, "ok"))))
		},
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/SecondRuleSetInvalid_NamesThatRuleSet
		Entry(
			"a mode that the drainer does not support yet",
			incidentv1alpha1.PodPolicy{
				Mode: incidentv1alpha1.DrainModeEvictionRequest,
			},
			`mode "EvictionRequest" is not supported yet`,
		),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/invalid selector
		Entry(
			"a pod selector that does not parse",
			incidentv1alpha1.PodPolicy{
				PodSelector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "app", Operator: metav1.LabelSelectorOpIn},
					},
				},
				Mode: incidentv1alpha1.DrainModeEvict,
			},
			"podPolicies[0]: failed to parse the podSelector",
		),
	)
})
