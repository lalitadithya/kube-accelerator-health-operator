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

var _ = Describe("The decision of a drain", func() {
	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewBuiltInDecision_StoresBeforePodChecks
	It("is recorded, with its rule set and its start, before any pod moves", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		before := time.Now().Add(-time.Second)

		// The pass that decides records the drain section with the condition InProgress, and moves no pod.
		drain := decideOnce(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the node with the rule "+ruleSet))
		Expect(drain.RuleSet).To(Equal(ruleSet))
		Expect(drain.Devices).To(BeEmpty())
		Expect(drain.StartTime.Time).To(BeTemporally(">=", before.Truncate(time.Second)))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "the pass that decides moves no pod")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the next pass acts on the recorded decision")
	})

	DescribeTable("records the devices of a partial drain, and none for a drain of the whole node",
		func(ctx SpecContext, kinds devices.Kinds, failure func(node string) v1alpha1.IncidentEntry,
			want []v1alpha1.EntitySelector, message string) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			createIncident(ctx, node.Name, failure(node.Name))
			quarantine(ctx, node)

			Expect(startDrain(ctx, newDrainer(ctx, kinds), node.Name).Devices).To(Equal(want))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, message+" with the rule "+ruleSet))
		},
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/built-in partial drain
		Entry("the failure of a GPU drains the pods of the GPU", gpuKinds(),
			func(string) v1alpha1.IncidentEntry { return gpuFailure("GPU-123") },
			[]v1alpha1.EntitySelector{gpu("GPU-123")}, "Draining the pods of GPU GPU-123"),
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/other recommended action drains the full node
		Entry("the failure of the node drains the whole node", gpuKinds(), nodeFailure,
			[]v1alpha1.EntitySelector(nil), "Draining the node"),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		// The scope covers each action of the remediation: a recovery that starts with a reboot needs the whole node.
		Entry("the failure of a GPU whose recovery starts with a reboot drains the whole node", gpuKinds(),
			func(string) v1alpha1.IncidentEntry {
				failure := gpuFailure("GPU-123")
				failure.Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{
					{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}

				return failure
			},
			[]v1alpha1.EntitySelector(nil), "Draining the node"),
	)

	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/partial drain off drains the full node
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/unsupported entity type is not usable
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/first usable entity wins when mixed
	// The drainer has no partialDrainEnabled switch: the kinds of the pod device mapper turn the partial drains on. A
	// device of a kind that the mapper does not record is an error, as an entity that NVSentinel cannot use. The
	// drainer differs on purpose from NVSentinel with partial drains off, and from its first usable entity: it does not
	// drain the whole node, or another device, in place of the device.
	DescribeTable("does not start, and fails until the failures change, for a device that the pod device mapper does "+
		"not record",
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
			Expect(drainSection(ctx, node.Name)).To(BeNil(), "the drain does not start")
			Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The drain does not start: the pod device mapper records no device of the kind "+kind),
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

			// A failure of the node needs the whole node: the drain starts after the quarantine stage records the new
			// generation.
			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeFailure(node.Name))
			})
			catchUp(ctx, node.Name)

			Expect(startDrain(ctx, r, node.Name).Devices).To(BeEmpty())
			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		},
		Entry("a GPU with no kind of the mapper", devices.Kinds{}, gpuFailure("GPU-123"), "GPU", "GPU GPU-123"),
		Entry("a NIC next to a GPU", gpuKinds(),
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
				Impact: []v1alpha1.Impact{{Selector: v1alpha1.EntitySelector{Kind: "NIC", Match: "eth0"}},
					gpuImpact("GPU-def")}},
			"NIC", "NIC eth0"),
	)

	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/no entities at all
	// NVSentinel retries the drain of a scoped action with no entity, and so does the drainer. The scope of the metric
	// of NVSentinel names a full drain: the drainer has no such metric.
	It("does not start, and fails, for an open failure of a device that names no device", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed,
			Status: metav1.ConditionTrue})
		quarantine(ctx, node)

		_, err := pass(ctx, newDrainer(ctx, gpuKinds()), node.Name)
		Expect(err).To(MatchError(ContainSubstring("the open failure DeviceFailed names no device")))
		Expect(drainSection(ctx, node.Name)).To(BeNil())
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"names no device"))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict/stop rule set on the state label, with failed writes
	// The state label of NVSentinel is a label of the quarantine. The specs inject no write failures, but the stop must
	// hold in each later pass.
	// A rule that turns the drain off stops the pipeline at the drain: the stage writes nothing.
	It("writes nothing when a stop rule set matches, and no pass moves a pod", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, map[string]string{"example.com/state": "quarantined"})
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Cordoned: true,
			Labels: []v1alpha1.AppliedLabel{{Key: "example.com/state", Value: "quarantined"}}},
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
	// The drainer differs on purpose: it trusts the condition Quarantined, and reads no quarantine section and no live
	// Node. Its Node rules read the cached Node as it is. Thus a quarantine label that the Node does not have yet does
	// not stop the drain.
	It("decides from the condition Quarantined and the cached Node as it is, with no quarantine section",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
				drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, map[string]string{"example.com/state": "healthy"})
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{
				Labels: []v1alpha1.AppliedLabel{{Key: "example.com/state", Value: "quarantined"}}},
				metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			r := newDrainer(ctx, nil)

			Expect(cachedIncident(getIncident(ctx, node.Name)).Status.Quarantine).To(BeNil(),
				"the cache of the drainer keeps no quarantine section")

			drain := startDrain(ctx, r, node.Name)
			Expect(drain.RuleSet).To(Equal(v1alpha1.RuleSetName(policy, "drain")),
				"the stop rule reads the Node, which does not have the label of the quarantine section")
		})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope
	// The drainer differs on purpose: a stop writes nothing, so no stage reads the devices of a stop.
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
	// The drainer differs on purpose: a stop writes nothing, so it is not terminal. Each pass reads the rules, and a
	// node that no longer matches the stop rule set gets its drain.
	It("drains the node when it no longer matches the stop rule set", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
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
		Expect(drainSection(ctx, node.Name).RuleSet).To(Equal(v1alpha1.RuleSetName(policy, "drain")))
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/missing node waits and is not a rule error
	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NodeMissingFromCache_RetriesInsteadOfGuessing
	It("waits, with no error and no write, while the cache has no Node of the Incident", func(ctx SpecContext) {
		evictPolicy(ctx)

		name := uniqueName("absent")
		createIncident(ctx, name, nodeFailure(name))
		recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)

		recorded := getIncident(ctx, name).ResourceVersion

		Expect(mustPass(ctx, newDrainer(ctx, nil), name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(recorded))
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
			Expect(err).To(MatchError(ContainSubstring("failed to decide the drain of node " + node.Name)))
		}

		Expect(drainSection(ctx, node.Name)).To(BeNil())
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/healthy event does not stop
	// NVSentinel: node-drainer/pkg/evaluator/entity_scope_test.go: TestEvaluateEventWithDatabase_HealthyEvent_DoesNotDrain
	// The rule of the drain reads the resolved failures, and turns the drain on. The drainer records Skipped for the
	// generation, so the remediation stage goes on.
	It("is not made for an Incident whose failures were resolved before the drain started: Skipped",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			resolved := gpuFailure("GPU-0")
			resolved.Status = metav1.ConditionFalse
			createIncident(ctx, node.Name, resolved)
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainSection(ctx, node.Name)).To(BeNil())
			Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonSkipped,
				"The failures of the node were resolved before the drain started"),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation)))

			recorded := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	// A predecessor that is not done gives no write.
	DescribeTable("is not made, and writes nothing, while no quarantine holds the node",
		func(ctx SpecContext, status metav1.ConditionStatus, reason string) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Cordoned: true},
				status, reason)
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
	// node-drainer does not drain a cancelled session. Here the quarantine stage cordons the node again, and the
	// condition Quarantined stays True, so the drainer decides from the cordon of the quarantine section.
	It("is made for a quarantined node that someone uncordoned", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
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
			"Draining the node with the rule "+ruleSet))

		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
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
	// The drainer applies its section with server-side apply and no resourceVersion, so a write of another stage does
	// not refuse the decision.
	It("is recorded although another stage wrote its section after the read of the pass", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)
		waitForCache(ctx, stale)

		remediation := &v1alpha1.RemediationStatus{RuleSet: "remediation/default", Action: "REBOOT"}
		_, err := stage.Record(ctx, env.Client, getIncident(ctx, node.Name), "remediation",
			&v1alpha1.IncidentStatus{Remediation: remediation},
			v1alpha1.StageCondition(stale, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "set by the spec"))
		Expect(err).NotTo(HaveOccurred())

		Expect(runPass(ctx, r, stale)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, node.Name)
		Expect(incident.Status.Drain.RuleSet).To(Equal(ruleSet))
		Expect(incident.Status.Remediation).To(Equal(remediation))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_RecordWriteFails_NeverEvicts
	// The drain section holds at most 64 devices, so the API server refuses a decision with 65 failed GPUs. With one
	// GPU less, the decision fits.
	It("moves no pod while the API server refuses the decision", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name, onGPU("GPU-0"))

		gpus := make([]string, 0, 65)
		for i := range 65 {
			gpus = append(gpus, "GPU-"+string(rune('A'+i/26))+string(rune('a'+i%26)))
		}

		gpus[0] = "GPU-0"
		createIncident(ctx, node.Name, gpuFailure(gpus...))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		for range 3 {
			_, err := pass(ctx, r, node.Name)
			Expect(err).To(MatchError(ContainSubstring("status.drain.devices")))
		}

		Expect(drainSection(ctx, node.Name)).To(BeNil())
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())

		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			spec.Incidents[0].Impact = spec.Incidents[0].Impact[:64]
		})
		catchUp(ctx, node.Name)

		Expect(startDrain(ctx, r, node.Name).Devices).To(HaveLen(64))

		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
	})

	// A rule can read the open failures of the Incident. node-drainer decides the drain with Node rules only.
	It("comes from a rule that reads the open failures of the Incident", func(ctx SpecContext) {
		policy := createPolicy(ctx, namedDrainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"),
			v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)

		ruleSet := v1alpha1.RuleSetName(policy, "gpus")
		Expect(startDrain(ctx, newDrainer(ctx, gpuKinds()), node.Name).RuleSet).To(Equal(ruleSet))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the pods of GPU GPU-0 with the rule "+ruleSet))
	})

	// No rule with a drain section: the policy does not specify the drain, and the stage writes nothing.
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

	// A rule with no drain section decides nothing for the drain, also with the highest priority.
	It("comes from the next rule when the rule with the highest priority has no drain section", func(ctx SpecContext) {
		policy := createPolicy(ctx,
			v1alpha1.PipelineRule{Name: "quarantine-only", Priority: 100, Match: nodeMatch("true"),
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}},
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)

		Expect(startDrain(ctx, newDrainer(ctx, nil), node.Name).RuleSet).To(
			Equal(v1alpha1.RuleSetName(policy, "drain")))
	})

	// A rule can read the failures, so a later failure can match a rule with a higher priority. The drain that runs
	// keeps its rule: the later failure only widens the drain, here to the whole node.
	It("keeps its rule while it runs, and a later failure that another rule matches only widens it",
		func(ctx SpecContext) {
			policy := createPolicy(ctx,
				withPriority(namedDrainRule("nodes", incidentMatch("incident.type == 'NodeFailed'"),
					v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeWaitForCompletion}), 10),
				namedDrainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"),
					v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, nil)
			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			ruleSet := v1alpha1.RuleSetName(policy, "gpus")
			Expect(startDrain(ctx, r, node.Name)).To(And(HaveField("RuleSet", ruleSet),
				HaveField("Devices", []v1alpha1.EntitySelector{gpu("GPU-0")})))

			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, nodeFailure(node.Name))
			})
			catchUp(ctx, node.Name)

			widened := decideOnce(ctx, r, node.Name)
			Expect(widened.RuleSet).To(Equal(ruleSet), "the drain keeps its rule")
			Expect(widened.Devices).To(BeEmpty(), "the failure of the node widens the drain to the whole node")
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DrainDecision_LabelChangeKeepsMethod
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded decision is kept
	It("holds until the drain ends, also when the Node starts to match another rule set", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("stop", 10, nodeMatch(`"hold" in node.metadata.labels`)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		decideOnce(ctx, r, node.Name)

		node.Labels["hold"] = "yes"
		Expect(env.Client.Update(ctx, node)).To(Succeed())

		// The decision records InProgress, and the next pass moves the pod.
		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		Expect(drainSection(ctx, node.Name).RuleSet).To(Equal(v1alpha1.RuleSetName(policy, "drain")))
	})
})
