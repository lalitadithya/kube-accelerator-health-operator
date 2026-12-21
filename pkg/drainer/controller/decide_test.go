package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// stateLabelStop is a stop rule that reads a label that the quarantine sets on the node.
const stateLabelStop = `"example.com/state" in node.metadata.labels && ` +
	`node.metadata.labels["example.com/state"] == "quarantined"`

// rebootFailure returns a GPU fault whose first step is a reboot: the incident service puts it in the node failure.
func rebootFailure(node string) v1alpha1.IncidentEntry {
	failure := nodeFailure(node)
	failure.Impact[0].Reason = gpuReason

	return failure
}

var _ = Describe("The plan of a drain", func() {
	DescribeTable("records the devices of a partial drain, and none for a drain of the whole node",
		func(ctx SpecContext, kinds devices.Kinds, failure func(node string) v1alpha1.IncidentEntry,
			want []v1alpha1.EntitySelector, message string) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			createPod(ctx, createNamespace(ctx), "app", node.Name, onGPU("GPU-123"))
			createIncident(ctx, node.Name, failure(node.Name))
			quarantine(ctx, node)

			Expect(startDrain(ctx, newDrainer(ctx, kinds), node.Name).Devices).To(Equal(want))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, message+""))
		},
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/built-in partial drain
		Entry("the failure of a GPU drains the pods of the GPU", gpuKinds(),
			func(string) v1alpha1.IncidentEntry { return gpuFailure("GPU-123") },
			[]v1alpha1.EntitySelector{gpu("GPU-123")}, "Draining the pods of GPU GPU-123"),
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/other recommended action drains the full node
		Entry("the failure of the node drains the whole node", gpuKinds(), nodeFailure,
			[]v1alpha1.EntitySelector(nil), "Draining the node"),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		Entry("the failure of a GPU whose recovery starts with a reboot drains the whole node", gpuKinds(),
			rebootFailure, []v1alpha1.EntitySelector(nil), "Draining the node"),
	)

	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/partial drain off drains the full node
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/unsupported entity type is not usable
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/first usable entity wins when mixed
	DescribeTable("is recorded with Failed, and moves no pod until the failures change, for a device that the pod "+
		"device mapper does not record",
		func(ctx SpecContext, kinds devices.Kinds, failure v1alpha1.IncidentEntry, kind, device string) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, failure)
			quarantine(ctx, node)
			r := newDrainer(ctx, kinds)

			_, err := pass(ctx, r, node.Name)
			Expect(err).To(MatchError(ContainSubstring("the pod device mapper records no device of the kind " + kind)))
			Expect(stage.DeviceNames(drainPlan(ctx, node.Name).Devices)).To(ContainSubstring(device),
				"the pass records the plan")
			Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"Cannot drain: the pod device mapper records no device of the kind "+kind),
				HaveField("Message", ContainSubstring("node "+node.Name+" cannot find the pods of "+device)),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation)))

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				_, err := pass(ctx, r, node.Name)
				Expect(err).To(MatchError(ContainSubstring("failed to drain node " + node.Name)))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a pass that fails again writes "+
				"nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no pod moves")

			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeFailure(node.Name))
			})
			catchUp(ctx, node.Name)

			Expect(startDrain(ctx, r, node.Name).Devices).To(BeEmpty())
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the pass that plans also moves the pods")
		},
		Entry("a GPU with no kind of the mapper", devices.Kinds{}, gpuFailure("GPU-123"), "GPU", "GPU GPU-123"),
		Entry("a NIC next to a GPU", gpuKinds(),
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed,
				Impact: []v1alpha1.Impact{{Entity: &v1alpha1.EntitySelector{Kind: "NIC", Match: "eth0"},
					Reason: "NicLinkDown", Agent: agent}, gpuImpact("GPU-def")}},
			"NIC", "NIC eth0"),
	)

	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/no entities at all
	It("does not start, and fails with no write, for an open failure of a device that names no device",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			createIncident(ctx, node.Name, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed,
				Impact: []v1alpha1.Impact{{Reason: gpuReason, Agent: agent}}})
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				_, err := pass(ctx, r, node.Name)
				Expect(err).To(MatchError(ContainSubstring("the failure DeviceFailed has an impact with no device")))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a plan error writes nothing")
			Expect(drainSection(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict/stop rule set on the state label, with failed writes
	It("writes nothing when a stop rule set matches, and no pass moves a pod", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, map[string]string{"example.com/state": "quarantined"})
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
			Operation: v1alpha1.QuarantineOperationQuarantine, Cordon: &v1alpha1.Cordon{},
			Labels: []v1alpha1.QuarantineLabel{{Key: "example.com/state", Value: "quarantined"}}}},
			metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		r := newDrainer(ctx, nil)

		recorded := getIncident(ctx, node.Name).ResourceVersion

		for range 3 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a stopped drain writes nothing")
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(drainSection(ctx, node.Name)).To(BeNil())
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule set reads the live Node of the pass, not the cache
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_ReadsLiveNode/label that the cache has not seen yet stops the drain
	It("decides from the condition Quarantined and the cached Node as it is, not from the quarantine section",
		func(ctx SpecContext) {
			createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
				drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, map[string]string{"example.com/state": "healthy"})
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
				Operation: v1alpha1.QuarantineOperationQuarantine,
				Labels:    []v1alpha1.QuarantineLabel{{Key: "example.com/state", Value: "quarantined"}}}},
				metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			r := newDrainer(ctx, nil)

			drain := startDrain(ctx, r, node.Name)
			Expect(drain.Policies).To(ConsistOf(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}),
				"the stop rule reads the Node, which does not have the label of the quarantine section")
		})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope
	It("writes nothing for a stop of a partial drain", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("partial-stop", 0, nodeMatch("true")))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(drainSection(ctx, node.Name)).To(BeNil())
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/stopped status is terminal
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded stop restores the terminal status
	It("drains the node when it no longer matches the stop rule set", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, map[string]string{"example.com/state": "quarantined"})
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(BeNil())

		node.Labels["example.com/state"] = "healthy"
		Expect(env.Client.Update(ctx, node)).To(Succeed())

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, r, node.Name)
			g.Expect(drainSection(ctx, node.Name)).NotTo(BeNil())
		}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Succeed())
		Expect(drainPlan(ctx, node.Name)).To(HaveField("Policies",
			ConsistOf(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict})))
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/missing node waits and is not a rule error
	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NodeMissingFromCache_RetriesInsteadOfGuessing
	It("fails, and writes nothing, while the cache has no Node of the Incident", func(ctx SpecContext) {
		evictPolicy(ctx)

		name := uniqueName("absent")
		createIncident(ctx, name, nodeFailure(name))
		recordQuarantine(ctx, name, cordonSection.DeepCopy(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		r := newDrainer(ctx, nil)

		recorded := getIncident(ctx, name).ResourceVersion

		for range 2 {
			_, err := pass(ctx, r, name)
			Expect(err).To(MatchError(ContainSubstring("failed to read node " + name + " from the cache")))
		}

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(recorded))
		Expect(drainSection(ctx, name)).To(BeNil())
		Expect(drainedOf(ctx, name)).To(BeNil())
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/evaluation error does not decide
	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_EvaluationErrorDoesNotDrain
	It("fails, and records nothing, when a rule set cannot be evaluated", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("broken", 10, nodeMatch(`node.metadata.labels["pool"] == "quarantine-only"`)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, map[string]string{"other": "value"})
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		for range 2 {
			_, err := pass(ctx, r, node.Name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the drain of node " + node.Name)))
		}

		Expect(drainSection(ctx, node.Name)).To(BeNil())
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/healthy event does not stop
	// NVSentinel: node-drainer/pkg/evaluator/entity_scope_test.go: TestEvaluateEventWithDatabase_HealthyEvent_DoesNotDrain
	It("is not made, and writes nothing, for an Incident whose failures were resolved before the drain started",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			resolved := gpuFailure("GPU-0")
			resolved.Impact[0].Resolved = true
			createIncident(ctx, node.Name, resolved)
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(drainSection(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	DescribeTable("is not made, and writes nothing, while no quarantine holds the node",
		func(ctx SpecContext, status metav1.ConditionStatus, reason string) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			recordQuarantine(ctx, node.Name, cordonSection.DeepCopy(), status, reason)
			r := newDrainer(ctx, nil)

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(drainSection(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(BeNil())
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite/Released session
		Entry("the quarantine was released", metav1.ConditionFalse, v1alpha1.ReasonUnquarantined),
		Entry("the failures were resolved before the quarantine applied", metav1.ConditionFalse,
			v1alpha1.ReasonSkipped),
	)

	It("is not made for an Incident that is being deleted", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		markDeleted(ctx, node.Name)
		r := newDrainer(ctx, nil)

		recorded := getIncident(ctx, node.Name).ResourceVersion

		for range 2 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite/Cancelled session
	It("is made for a quarantined node that someone uncordoned", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		setCordon(ctx, node.Name, true)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		setCordon(ctx, node.Name, false)

		startDrain(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the node"))
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite/no NodeHealth object
	It("is not made for a node with no Incident", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)

		result, err := newDrainer(ctx, nil).Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: node.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_WriteLosesToAnotherSection_RecordsAfterTheRequeue
	It("is recorded although another stage wrote its section after the read of the pass", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)
		waitForCache(ctx, stale)

		remediation := &v1alpha1.RemediationStatus{Plan: &v1alpha1.RemediationPlan{
			Parameters: map[string]string{"mode": "warm"}}, ObservedGeneration: stale.Generation}
		_, err := stage.Record(ctx, env.Client, getIncident(ctx, node.Name), "remediation",
			&v1alpha1.IncidentStatus{Remediation: remediation},
			v1alpha1.StageCondition(stale, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "set by the spec"))
		Expect(err).NotTo(HaveOccurred())

		Expect(runPass(ctx, r, stale)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, node.Name)
		Expect(incident.Status.Drain).To(HaveField("Plan", Not(BeNil())))
		Expect(incident.Status.Remediation).To(Equal(remediation))
	})

	It("comes from a rule that reads the failure of the plan", func(ctx SpecContext) {
		createPolicy(ctx, namedDrainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"),
			v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createPod(ctx, createNamespace(ctx), "app", node.Name, onGPU("GPU-0"))
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)

		Expect(startDrain(ctx, newDrainer(ctx, gpuKinds()), node.Name).Policies).To(
			ConsistOf(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the pods of GPU GPU-0"))
	})

	It("writes nothing when no rule with a drain section matches an open failure", func(ctx SpecContext) {
		createPolicy(ctx, namedDrainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"),
			v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(drainSection(ctx, node.Name)).To(BeNil())
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	It("comes from the next rule when the rule with the highest priority has no drain section", func(ctx SpecContext) {
		createPolicy(ctx,
			v1alpha1.PipelineRule{Name: "quarantine-only", Priority: 100, Match: nodeMatch("true"),
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}},
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)

		Expect(startDrain(ctx, newDrainer(ctx, nil), node.Name).Policies).To(
			ConsistOf(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DrainDecision_LabelChangeKeepsMethod
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded decision is kept
	It("holds until the drain ends, also when the Node starts to match another rule set", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("stop", 10, nodeMatch(`"hold" in node.metadata.labels`)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		planned := planOnce(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())

		node.Labels["hold"] = "yes"
		Expect(env.Client.Update(ctx, node)).To(Succeed())

		Expect(mustPass(ctx, r, node.Name)).To(deadlineResult(time.Minute), "the drain waits for the end of the pod")
		Expect(drainPlan(ctx, node.Name)).To(Equal(planned))

		endPod(ctx, namespace, "app")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained the node"))
		Expect(drainPlan(ctx, node.Name)).To(HaveField("Policies",
			ConsistOf(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict})))
	})
})
