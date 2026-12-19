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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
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

		// The pass that decides records only the drain section. The next pass records the condition.
		drain := decideOnce(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(BeNil())
		Expect(drain.RuleSet).To(Equal(ruleSet))
		Expect(drain.Devices).To(BeEmpty())
		Expect(drain.StartTime.Time).To(BeTemporally(">=", before.Truncate(time.Second)))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "the pass that decides moves no pod")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the node with the rule "+ruleSet))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "the pass that records InProgress moves no pod")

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
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NewDecision_RecordsPartialDrainScope/partial drain off drains the full node
		Entry("the failure of a GPU drains the whole node when the pod device mapper records no GPU", devices.Kinds{},
			func(string) v1alpha1.IncidentEntry { return gpuFailure("GPU-123") },
			[]v1alpha1.EntitySelector(nil), "Draining the node"),
	)

	// The drainer has no partialDrainEnabled switch and no scoped actions. The kinds of the pod device mapper turn the
	// partial drains on, and the type of a failure gives the scope.
	DescribeTable("come from the open failures of the Incident",
		func(kinds devices.Kinds, failures []v1alpha1.IncidentEntry, want []v1alpha1.EntitySelector, wantFull bool) {
			r := &Reconciler{informers: informers.NewInformers(nil, nil, kinds)}
			incident := &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
				Spec:       v1alpha1.IncidentSpec{Incidents: failures},
			}

			devices, full := r.drainDevices(GinkgoT().Context(), incident)
			Expect(devices).To(Equal(want))
			Expect(full).To(Equal(wantFull))
		},
		// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/disabled drains the full node
		Entry("a GPU drains the whole node when the pod device mapper records no GPU", devices.Kinds{},
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, []v1alpha1.EntitySelector(nil), true),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/built-in scoped action
		Entry("a GPU whose recovery is at the scope of the device drains its pods", gpuKinds(),
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, []v1alpha1.EntitySelector{gpu("GPU-0")}, false),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/action that is not scoped drains the full node
		Entry("a GPU whose recovery is at the scope of the node drains the whole node", gpuKinds(),
			[]v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue,
				Impact: []v1alpha1.Impact{gpuImpact("GPU-0")}}},
			[]v1alpha1.EntitySelector(nil), true),
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/unsupported entity type is not usable
		// The drainer differs on purpose: it drains the whole node, where NVSentinel retries with no drain.
		Entry("a device of a kind that the pod device mapper does not record drains the whole node", gpuKinds(),
			[]v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
				Impact: []v1alpha1.Impact{{Selector: v1alpha1.EntitySelector{Kind: "NIC", Match: "eth0"}}}}},
			[]v1alpha1.EntitySelector(nil), true),
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/first usable entity wins when mixed
		// The drainer differs on purpose: the drain cannot find the pods of the NIC, so it drains the whole node.
		Entry("a GPU and a device of a kind that the mapper does not record drain the whole node", gpuKinds(),
			[]v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
				Impact: []v1alpha1.Impact{
					{Selector: v1alpha1.EntitySelector{Kind: "NIC", Match: "eth0"}}, gpuImpact("GPU-def"),
				}}},
			[]v1alpha1.EntitySelector(nil), true),
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/no entities at all
		// The decision then drains the whole node.
		Entry("a failure of a device that names no device gives no device", gpuKinds(),
			[]v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue}},
			[]v1alpha1.EntitySelector(nil), false),
	)

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HeldFaultsThatMustNotDrain_NeverEvict/stop rule set on the state label, with failed writes
	// The state label of NVSentinel is a label of the quarantine. The specs inject no write failures, but the stop must
	// hold in each later pass.
	It("stops the drain when a stop rule set matches, and no later pass moves a pod", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Cordoned: true,
			Labels: []v1alpha1.AppliedLabel{{Key: "example.com/state", Value: "quarantined"}}},
			metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		r := newDrainer(ctx, nil)

		// The decision of a stop is a drain section with no start. The next pass records the condition Stopped.
		ruleSet := v1alpha1.RuleSetName(policy, "stop")
		stop := &v1alpha1.DrainStatus{RuleSet: ruleSet, ObservedGeneration: getIncident(ctx, node.Name).Generation}
		Expect(decideOnce(ctx, r, node.Name)).To(Equal(stop))

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The rule "+ruleSet+" turns the drain off: the node is not drained"))
		Expect(drainSection(ctx, node.Name)).To(Equal(stop))

		recorded := getIncident(ctx, node.Name).ResourceVersion

		for range 3 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a stopped drain writes nothing")
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule set reads the live Node of the pass, not the cache
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_ReadsLiveNode/label that the cache has not seen yet stops the drain
	// The drainer applies the quarantine section to the cached Node, so a quarantine label that the cache does not
	// have yet stops the drain.
	It("decides on the Node with the labels of the quarantine, which the cache can lag", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("stop", 0, nodeMatch(stateLabelStop)))
		node := createNode(ctx, map[string]string{"example.com/state": "healthy"})
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{
			Labels: []v1alpha1.AppliedLabel{{Key: "example.com/state", Value: "quarantined"}}},
			metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		r := newDrainer(ctx, nil)

		ruleSet := v1alpha1.RuleSetName(policy, "stop")
		Expect(decideOnce(ctx, r, node.Name)).To(And(HaveField("RuleSet", ruleSet), HaveField("StartTime", BeNil())))

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The rule "+ruleSet+" turns the drain off"))
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule_KeepsPartialScope
	// The drainer differs on purpose: no drain runs, and no stage reads the devices of a stop.
	It("records only the rule set of a stop of a partial drain", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("partial-stop", 0, nodeMatch("true")))
		node := createNode(ctx, nil)
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		ruleSet := v1alpha1.RuleSetName(policy, "partial-stop")
		stop := &v1alpha1.DrainStatus{RuleSet: ruleSet, ObservedGeneration: getIncident(ctx, node.Name).Generation}
		Expect(decideOnce(ctx, r, node.Name)).To(Equal(stop))

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			ruleSet))
		Expect(drainSection(ctx, node.Name)).To(Equal(stop))
	})

	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/stopped status is terminal
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/recorded stop restores the terminal status
	It("keeps a stop, also when the node no longer matches the stop rule set", func(ctx SpecContext) {
		policy := createPolicy(ctx, stopRule("stop", 10, nodeMatch(stateLabelStop)),
			drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: v1alpha1.RuleSetName(policy, "stop")},
			metav1.ConditionFalse, v1alpha1.ReasonStopped)
		r := newDrainer(ctx, nil)

		recorded := getIncident(ctx, node.Name).ResourceVersion

		for range 2 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped, ""))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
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
	It("is not made for an Incident whose failures are resolved", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		resolved := gpuFailure("GPU-0")
		resolved.Status, resolved.Impact = metav1.ConditionFalse, nil
		createIncident(ctx, node.Name, resolved)
		quarantine(ctx, node)

		recorded := getIncident(ctx, node.Name).ResourceVersion

		Expect(mustPass(ctx, newDrainer(ctx, gpuKinds()), node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	DescribeTable("is not made while no quarantine holds the node for the drainer",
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
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite/Released session
		Entry("the quarantine was released", metav1.ConditionFalse, v1alpha1.ReasonUnquarantined),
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

	It("stops the drain when no rule with a drain section matches an open failure", func(ctx SpecContext) {
		createPolicy(ctx, namedDrainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"),
			v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		// The decision of a stop with no rule is a drain section with no rule and no start.
		stop := &v1alpha1.DrainStatus{ObservedGeneration: getIncident(ctx, node.Name).Generation}
		Expect(decideOnce(ctx, r, node.Name)).To(Equal(stop))

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"No rule of the PipelinePolicies with a drain section matches an open failure of the node: it is not "+
				"drained"))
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

		// The pass after the decision records InProgress, and the next pass moves the pod.
		mustPass(ctx, r, node.Name)
		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		Expect(drainSection(ctx, node.Name).RuleSet).To(Equal(v1alpha1.RuleSetName(policy, "drain")))
	})
})
