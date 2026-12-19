package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// withGrace sets the termination grace period of the pod.
func withGrace(seconds int64) podOption {
	return func(pod *corev1.Pod) { pod.Spec.TerminationGracePeriodSeconds = new(seconds) }
}

// mixedPolicies returns the pod policies of the pod policy scenarios of NVSentinel, for the pods of namespace. The
// modes AllowCompletion, Immediate and DeleteAfterTimeout are WaitForCompletion, Evict and DeleteAfterTimeout.
func mixedPolicies(namespace string, timeout time.Duration) v1alpha1.PipelineRule {
	namespaces := []string{namespace}

	return drainRule(
		v1alpha1.PodPolicy{Namespaces: namespaces, PodSelector: labelled("protected", "yes"),
			Mode: v1alpha1.DrainModeWaitForCompletion},
		v1alpha1.PodPolicy{Namespaces: namespaces, PodSelector: &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: "role", Operator: metav1.LabelSelectorOpIn, Values: []string{"worker", "overlap"},
			}},
		}, Mode: v1alpha1.DrainModeEvict},
		v1alpha1.PodPolicy{Namespaces: namespaces, PodSelector: labelled("role", "bounded"),
			Mode: v1alpha1.DrainModeDeleteAfterTimeout, Timeout: &metav1.Duration{Duration: timeout}},
	)
}

// restartDrainAt records the drain section again with the given start, as a drainer recorded it before a restart.
func restartDrainAt(ctx context.Context, name string, start time.Time) {
	drain := drainSection(ctx, name)
	drain.StartTime = new(metav1.NewTime(start))
	seedDrain(ctx, name, drain, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
}

var _ = Describe("A drain that runs", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a fault of the whole node drains the node and records Succeeded
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestUpdateLane_Records_PutADrainThatRunsInTheSecondLane/an own-mode Running record of the session
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestUpdateLane_Records_PutADrainThatRunsInTheSecondLane/a Succeeded record
	// NVSentinel: node-drainer/pkg/queue/queue_test.go: TestPriorityQueue_DrainingNodesStayLowPriorityUntilCleared
	// The state label of NVSentinel and its failed update have no counterpart: the condition Drained is the state.
	It("evicts the pods of the node, waits for a change of its pods, and records Succeeded", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		generation := getIncident(ctx, node.Name).Generation
		before := time.Now().Add(-time.Second).Truncate(time.Second)

		started := startDrain(ctx, r, node.Name).StartTime
		Expect(started.Time).To(BeTemporally(">=", before), "the drain starts in the pass that decides")

		// The format: a change of a pod queues the next pass, so the pass asks for no requeue.
		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult), "a drain that runs waits for a change of its pods")
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())

		endPod(ctx, namespace, "app")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}), "a drain that ends asks for no requeue")
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained the node with the rule "+ruleSet))
		Expect(drainSection(ctx, node.Name)).To(Equal(&v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: started,
			ObservedGeneration: generation}), "the end keeps the start of the drain")

		// A pod that starts after the drain stays: a pass after the end writes nothing and evicts nothing.
		createPod(ctx, namespace, "late", node.Name)
		recorded := getIncident(ctx, node.Name).ResourceVersion

		for range 2 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		Expect(evicted(ctx, namespace, "late")).To(BeFalse())
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a GPU fault evicts only the pods of its GPU and a second fault of the GPU joins
	// The second failure of the GPU is a new reason of the impact on the GPU, as the incident service records it.
	It("evicts only the pods of a failed GPU, and a second failure of the GPU joins it", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
		createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
		createPod(ctx, namespace, "cpu", node.Name)
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		recorded := startDrain(ctx, r, node.Name)
		Expect(recorded.Devices).To(Equal([]v1alpha1.EntitySelector{gpu("GPU-0")}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the pods of GPU GPU-0 with the rule "+ruleSet))

		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "gpu-0")).To(BeTrue())

		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			spec.Incidents[0].Impact[0].Reasons = append(spec.Incidents[0].Impact[0].Reasons, "XidError")
		})
		catchUp(ctx, node.Name)

		// The format: the pass asks for a requeue when the evicted pod counts as stuck (its deletion and grace), not a poll.
		Expect(mustPass(ctx, r, node.Name)).To(deadlineResult(time.Minute))
		Expect(drainSection(ctx, node.Name)).To(Equal(recorded), "a failure that joins keeps the drain and its start")

		endPod(ctx, namespace, "gpu-0")

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained the pods of GPU GPU-0 with the rule "+ruleSet))
		Expect(evicted(ctx, namespace, "gpu-1")).To(BeFalse(), "the pod does not use GPU-0")
		Expect(evicted(ctx, namespace, "cpu")).To(BeFalse(), "the pod does not use GPU-0")
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_HeldFaults_DrainAndRecordSucceeded/a GPU drain goes on after its fault cleared
	// A PodDisruptionBudget refuses the evictions of the pod until the failure of its GPU ends, as the injected
	// failures of NVSentinel do.
	It("goes on for a GPU whose failure is resolved while the failure of another GPU is open", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"),
			withLabels(map[string]string{"app": "gpu-0"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "gpu-0")
		createIncident(ctx, node.Name, gpuFailure("GPU-0", "GPU-1"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		startDrain(ctx, r, node.Name)
		// The format: the refused eviction fails the pass, and the rate limiter retries it, in place of a 30 s poll.
		expectRefusedEviction(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "gpu-0")).To(BeFalse())

		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			spec.Incidents[0].Impact = []v1alpha1.Impact{gpuImpact("GPU-1")}
		})
		catchUp(ctx, node.Name)

		expectRefusedEviction(ctx, r, node.Name)
		Expect(drainSection(ctx, node.Name).Devices).To(Equal([]v1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-1")}),
			"a failure that ends does not narrow the drain")

		unblock()

		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "gpu-0")).To(BeTrue(), "the drain evicts the pod after the failure ended")

		endPod(ctx, namespace, "gpu-0")

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		Expect(drainSection(ctx, node.Name).Devices).To(Equal([]v1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-1")}))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a whole-node fault and a scoped record
	It("widens a partial drain to the whole node for a failure of the node, before its next step", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
		createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
		createPod(ctx, namespace, "cpu", node.Name)
		createIncident(ctx, node.Name, gpuFailure("GPU-0"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		started := startDrain(ctx, r, node.Name).StartTime

		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			spec.Incidents = append(spec.Incidents, nodeFailure(node.Name))
		})

		// The drainer waits until the quarantine stage records the new generation.
		recorded := getIncident(ctx, node.Name).ResourceVersion
		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "the drainer waits for Quarantined")

		catchUp(ctx, node.Name)

		// The pass that widens the drain records the wider section with the generation of the new failure, and the
		// condition InProgress of the wider drain. The next pass runs its first step.
		generation := getIncident(ctx, node.Name).Generation

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainSection(ctx, node.Name)).To(Equal(&v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: started,
			ObservedGeneration: generation}))
		Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the node with the rule "+ruleSet), HaveField("ObservedGeneration", generation)))

		for _, name := range []string{"gpu-0", "gpu-1", "cpu"} {
			Expect(evicted(ctx, namespace, name)).To(BeFalse(), "the pass that widens the drain moves no pod")
		}

		mustPass(ctx, r, node.Name)

		for _, name := range []string{"gpu-0", "gpu-1", "cpu"} {
			Expect(evicted(ctx, namespace, name)).To(BeTrue())
		}
	})

	DescribeTable("is widened only by the open failures that need more than it moves",
		func(kinds devices.Kinds, recorded []v1alpha1.EntitySelector, failures []v1alpha1.IncidentEntry,
			wantWidened bool, wantDevices []v1alpha1.EntitySelector) {
			r := &Reconciler{informers: informers.NewInformers(nil, nil, kinds)}
			incident := &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", Generation: 2},
				Spec:       v1alpha1.IncidentSpec{Incidents: failures},
				Status: v1alpha1.IncidentStatus{Conditions: []metav1.Condition{{Type: v1alpha1.ConditionDrained,
					Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress, ObservedGeneration: 1}}},
			}
			drain := &v1alpha1.DrainStatus{RuleSet: "policy/drain", Devices: recorded, ObservedGeneration: 1}

			widened, err := r.widen(incident, drain)
			Expect(err).NotTo(HaveOccurred())

			if !wantWidened {
				Expect(widened).To(BeNil(), "a drain that covers the failures goes on")

				return
			}

			decision, err := r.decideStartedDrain(GinkgoT().Context(), incident, drain,
				stage.CurrentCondition(incident, v1alpha1.ConditionDrained))
			Expect(err).NotTo(HaveOccurred())
			Expect(decision.failure).NotTo(HaveOccurred())
			Expect(decision.drain.Devices).To(Equal(wantDevices))
			Expect(decision.drain.RuleSet).To(Equal("policy/drain"))
			Expect(decision.drain.ObservedGeneration).To(Equal(int64(2)))
			Expect(decision.condition).To(HaveField("Reason", v1alpha1.ReasonInProgress))
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a Running record of the scope
		Entry("a failure of the GPU of the drain joins it", gpuKinds(), []v1alpha1.EntitySelector{gpu("GPU-0")},
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, false, nil),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a whole-node record for a scoped fault
		Entry("a failure of a GPU joins a drain of the whole node", gpuKinds(), []v1alpha1.EntitySelector(nil),
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, false, nil),
		Entry("a failure of a device that the pod device mapper does not record joins a drain of the whole node",
			devices.Kinds{}, []v1alpha1.EntitySelector(nil), []v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, false, nil),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a whole-node fault and a scoped record
		Entry("a failure of the node widens a partial drain to the whole node", gpuKinds(),
			[]v1alpha1.EntitySelector{gpu("GPU-0")},
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0"), nodeFailure("node-a")}, true,
			[]v1alpha1.EntitySelector(nil)),
		Entry("a failure of another GPU adds the GPU to a partial drain", gpuKinds(),
			[]v1alpha1.EntitySelector{gpu("GPU-1")}, []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}, true,
			[]v1alpha1.EntitySelector{gpu("GPU-0"), gpu("GPU-1")}),
	)

	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_RecordedDecision_KeepsRecordedScope/partial drain stays partial after partialDrainEnabled turns off
	// The drainer differs on purpose: it has no partialDrainEnabled switch. When the pod device mapper no longer
	// records the kind, the drain cannot find the pods of the devices. It stops with Failed, and does not widen to the
	// whole node.
	It("stops with Failed when the pod device mapper no longer records the kind of its devices", func() {
		r := &Reconciler{informers: informers.NewInformers(nil, nil, devices.Kinds{})}
		incident := &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", Generation: 2},
			Spec:       v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{gpuFailure("GPU-0")}},
		}
		drain := &v1alpha1.DrainStatus{RuleSet: "policy/drain", Devices: []v1alpha1.EntitySelector{gpu("GPU-0")}}

		decision, err := r.decideStartedDrain(GinkgoT().Context(), incident, drain, metav1.Condition{})
		Expect(err).NotTo(HaveOccurred())
		Expect(decision.drain).To(BeIdenticalTo(drain))
		Expect(decision.failure).To(MatchError(ContainSubstring(
			"the pod device mapper records no device of the kind GPU, so a partial drain of node node-a")))
		Expect(decision.condition).To(And(HaveField("Reason", v1alpha1.ReasonFailed),
			HaveField("Message", HavePrefix(
				"The drain stops: the pod device mapper records no device of the kind GPU"))))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_DecisionWriteRefused_RunningDrainsStillEnd
	// BUG: decide widens the drain before the next step, and the pass ends when the write of step 3 fails. Here the API
	// server refuses the record, because the drain section holds at most 64 devices. So the drain of GPU-1, with no pod
	// left, never ends. NVSentinel ends the drain that runs (ADR-067 step 2). The fix: execute runs the step of the
	// recorded drain when the write of the widened drain fails.
	PIt("ends when the API server refuses its widening for a new failure", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "gpu-2", node.Name, onGPU("GPU-2"))
		createIncident(ctx, node.Name, gpuFailure("GPU-1"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		Expect(startDrain(ctx, r, node.Name).Devices).To(Equal([]v1alpha1.EntitySelector{gpu("GPU-1")}))

		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			for i := 2; i <= 65; i++ {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact(fmt.Sprintf("GPU-%d", i)))
			}
		})

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, r, node.Name)
			g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		}).WithContext(ctx).WithTimeout(5*time.Second).Should(Succeed(),
			"the drain of GPU-1 has no pod left, so it must end")
		Expect(evicted(ctx, namespace, "gpu-2")).To(BeFalse(),
			"the drainer must not drain GPU-2 while the API server refuses its record")
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for AllowCompletion mode waits only for pods leveraging given GPU UUID
	// The event of NVSentinel that lists the pods that the drain waits for has no counterpart.
	It("with the mode WaitForCompletion waits only for the pods of the failed GPU", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeWaitForCompletion}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		target := createPod(ctx, namespace, "running-pod-1", node.Name, onGPU("GPU-123"))
		createPod(ctx, namespace, "running-pod-2", node.Name, onGPU("GPU-456"))
		createPod(ctx, namespace, "running-pod-3", node.Name)
		createIncident(ctx, node.Name, gpuFailure("GPU-123"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		startDrain(ctx, r, node.Name)

		for range 3 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))

		completePod(ctx, target)

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))

		for _, name := range []string{"running-pod-1", "running-pod-2", "running-pod-3"} {
			Expect(evicted(ctx, namespace, name)).To(BeFalse(), "WaitForCompletion evicts no pod")
		}
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for ImmediateEviction mode only evicts NotReady but not Failed pods leveraging the given GPU UUID
	It("of a GPU evicts a pod that is not ready, and leaves a pod that failed", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		failed := createPod(ctx, namespace, "pod-1", node.Name, onGPU("GPU-123"))
		setPodStatus(ctx, failed, corev1.PodFailed, corev1.ConditionFalse, time.Now())
		notReady := createPod(ctx, namespace, "pod-2", node.Name, onGPU("GPU-123"))
		setPodStatus(ctx, notReady, corev1.PodRunning, corev1.ConditionFalse, time.Now().Add(-10*time.Minute))
		createIncident(ctx, node.Name, gpuFailure("GPU-123"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		startDrain(ctx, r, node.Name)
		mustPass(ctx, r, node.Name)

		Expect(evicted(ctx, namespace, "pod-2")).To(BeTrue(), "a pod that is not ready can still hold the GPU")
		Expect(evicted(ctx, namespace, "pod-1")).To(BeFalse(), "a pod that failed holds no device")
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain for DeleteAfterTimeout mode only evicts for pods leveraging given GPU UUID
	It("with the mode DeleteAfterTimeout deletes only the pods of the failed GPU after the timeout", func(ctx SpecContext) {
		ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Minute))), "drain")
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "pod-1", node.Name, onGPU("GPU-123"))
		createPod(ctx, namespace, "pod-2", node.Name, onGPU("GPU-456"))
		createIncident(ctx, node.Name, gpuFailure("GPU-123"))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
			StartTime: new(metav1.NewTime(time.Now().Add(-2 * time.Minute))),
			Devices:   []v1alpha1.EntitySelector{gpu("GPU-123")}}, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		r := newDrainer(ctx, gpuKinds())

		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "pod-1")).To(BeTrue(), "the timeout is over, so the drain deletes the pod")
		Expect(evicted(ctx, namespace, "pod-2")).To(BeFalse())

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/Partial drain failure if GPU pod is missing device annotation
	It("of a GPU fails, and moves no pod, while a pod with a GPU has no device annotation", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "running-pod-1", node.Name, func(pod *corev1.Pod) {
			onGPU("GPU-123")(pod)
			pod.Annotations = nil
		})
		createIncident(ctx, node.Name, gpuFailure("GPU-123"))
		quarantine(ctx, node)
		r := newDrainer(ctx, gpuKinds())

		startDrain(ctx, r, node.Name)

		for range 2 {
			// The format: the failed step returns its error, and the rate limiter retries it, in place of a 30 s poll.
			_, err := pass(ctx, r, node.Name)
			Expect(err).To(MatchError(ContainSubstring("missing device annotation")))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
		Expect(evicted(ctx, namespace, "running-pod-1")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_ProcessEvent/DaemonSet pods are ignored during eviction
	It("leaves the pods of DaemonSets, and does not wait for them", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "daemonset-pod", node.Name, ownedBy("apps/v1", "DaemonSet"))
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		startDrain(ctx, r, node.Name)
		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())

		endPod(ctx, namespace, "app")

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		Expect(evicted(ctx, namespace, "daemonset-pod")).To(BeFalse())
	})

	Context("with the mode DeleteAfterTimeout", func() {
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_OldFault_GetsTheFullTimeout/a fault reported 2 hours ago waits the timeout from the start of its record
		// The Incident records no time of the report of a failure: the quarantine that started 2 hours ago stands
		// for the old report. The timeout counts from the start of the drain.
		It("gives an old failure the whole timeout from the start of the drain", func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "batch", node.Name)
			incident := createIncident(ctx, node.Name, nodeFailure(node.Name))
			_, err := stage.Record(ctx, env.Client, incident, quarantineStage,
				&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, metav1.Condition{
					Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded,
					Message: "set by the spec", LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Hour)),
				})
			Expect(err).NotTo(HaveOccurred())
			r := newDrainer(ctx, nil)

			before := time.Now().Add(-time.Second).Truncate(time.Second)
			Expect(startDrain(ctx, r, node.Name).StartTime.Time).To(BeTemporally(">=", before),
				"the drain starts in the pass that decides, not when the failure was reported")

			for range 2 {
				// The format: the pass asks for a requeue at the timeout of the pod, in place of a 30 s poll.
				Expect(mustPass(ctx, r, node.Name)).To(deadlineResult(time.Hour))
			}

			Expect(evicted(ctx, namespace, "batch")).To(BeFalse(), "the pod gets the whole timeout")
		})

		// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_OldFault_GetsTheFullTimeout/a record that started 61 minutes ago force-deletes the pod
		It("deletes the pods when the drain started longer ago than the timeout", func(ctx SpecContext) {
			ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour))), "drain")
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "batch", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)

			started := metav1.NewTime(time.Now().Add(-61 * time.Minute))
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: &started},
				metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			r := newDrainer(ctx, nil)

			mustPass(ctx, r, node.Name)
			Expect(gone(ctx, namespace, "batch")).To(BeTrue())

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			Expect(drainSection(ctx, node.Name).StartTime.Time).To(BeTemporally("~", started.Time, time.Second),
				"the drain keeps its start")
		})

		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_DeleteAfterTimeoutThenAllowCompletion
		It("waits for the pods of WaitForCompletion after it deleted its own pods", func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, mixedPolicies(namespace, time.Minute)), "drain")
			node := createNode(ctx, nil)
			createPod(ctx, namespace, "bounded", node.Name, withLabels(map[string]string{"role": "bounded"}))
			protected := createPod(ctx, namespace, "protected", node.Name,
				withLabels(map[string]string{"protected": "yes"}))
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
				StartTime: new(metav1.NewTime(time.Now().Add(-2 * time.Minute)))},
				metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			r := newDrainer(ctx, nil)

			mustPass(ctx, r, node.Name)
			Expect(gone(ctx, namespace, "bounded")).To(BeTrue())
			Expect(evicted(ctx, namespace, "protected")).To(BeFalse())

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))

			completePod(ctx, protected)

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		})
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_AllowCompletion_NeverEndsWhileThePodRuns
	// The gauge of the start of the wait has no counterpart: the drain section records the start.
	It("with the mode WaitForCompletion evicts nothing and does not end while the pod runs", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeWaitForCompletion}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		job := createPod(ctx, namespace, "job", node.Name)
		runPod(ctx, job)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		started := startDrain(ctx, r, node.Name).StartTime

		for range 3 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
		}

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
		Expect(evicted(ctx, namespace, "job")).To(BeFalse())

		endPod(ctx, namespace, "job")

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		Expect(drainSection(ctx, node.Name).StartTime).To(Equal(started))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreDrain_CrashAfterTheRecord_ActsOnceAfterRestart/built-in drain: the evictions fail until the restart
	// A PodDisruptionBudget refuses the evictions until the restart, as the injected failures of NVSentinel do.
	It("records the drain before it acts, and a restarted drainer acts on the record", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "app")
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		recorded := startDrain(ctx, r, node.Name)
		Expect(recorded).NotTo(BeNil(), "the record exists before the first action")

		// The format: the refused eviction fails the pass, and the rate limiter retries it, in place of a 30 s poll.
		expectRefusedEviction(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())

		unblock()

		restarted := newDrainer(ctx, nil)

		Expect(mustPass(ctx, restarted, node.Name)).To(Equal(waitResult))
		Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the restarted drainer acts on the stored record")
		Expect(drainSection(ctx, node.Name)).To(Equal(recorded), "the restarted drainer starts no second drain")

		endPod(ctx, namespace, "app")

		mustPass(ctx, restarted, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
	})
})

var _ = Describe("The pod policies of a drain", func() {
	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesMixedModesAndRestart_PreservesDrainModes
	// The timeout counts from the start of the drain, not from the creation of the event. The restart replays the
	// drain with a start 6 minutes ago. The system namespace of NVSentinel has no counterpart.
	It("move each pod in the mode of its pod policy, across a restart, and leave the pods they do not select",
		func(ctx SpecContext) {
			workloads, unmanaged := createNamespace(ctx), createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(workloads, 5*time.Minute))
			node := createNode(ctx, nil)
			other := createNode(ctx, nil)

			createPod(ctx, workloads, "immediate", node.Name, withLabels(map[string]string{"role": "worker"}))
			createPod(ctx, workloads, "unmatched", node.Name)
			protected := createPod(ctx, workloads, "protected", node.Name,
				withLabels(map[string]string{"role": "overlap", "protected": "yes"}))
			createPod(ctx, workloads, "bounded", node.Name, withLabels(map[string]string{"role": "bounded"}))
			createPod(ctx, unmanaged, "outside-policy-namespace", node.Name,
				withLabels(map[string]string{"role": "worker"}))
			createPod(ctx, workloads, "other-node", other.Name, withLabels(map[string]string{"role": "worker"}))
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			startDrain(ctx, r, node.Name)
			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, workloads, "immediate")).To(BeTrue())

			endPod(ctx, workloads, "immediate")

			running := func(namespace string, names ...string) {
				for _, name := range names {
					Expect(evicted(ctx, namespace, name)).To(BeFalse(), "pod %s/%s must not move", namespace, name)
				}
			}

			running(workloads, "unmatched", "protected", "bounded", "other-node")
			running(unmanaged, "outside-policy-namespace")

			// The format: the pass asks for a requeue at the timeout of the bounded pod, in place of a 30 s poll.
			Expect(mustPass(ctx, r, node.Name)).To(deadlineResult(5*time.Minute), "the bounded pod waits for its timeout")
			running(workloads, "protected", "bounded")

			restartDrainAt(ctx, node.Name, time.Now().Add(-6*time.Minute))
			restarted := newDrainer(ctx, nil)

			mustPass(ctx, restarted, node.Name)
			Expect(gone(ctx, workloads, "bounded")).To(BeTrue(), "only the bounded pod goes after its timeout")
			running(workloads, "protected")

			Expect(mustPass(ctx, restarted, node.Name)).To(Equal(waitResult), "the drain waits for the protected pod")
			running(workloads, "unmatched")

			completePod(ctx, protected)

			mustPass(ctx, restarted, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			running(workloads, "unmatched", "other-node")
			running(unmanaged, "outside-policy-namespace")
		})

	It("delete the overdue pods of the mode Evict in a pass of their own, and run the next mode in the next pass",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, mixedPolicies(namespace, time.Minute)), "drain")
			node := createNode(ctx, nil)
			immediate := createPod(ctx, namespace, "immediate", node.Name, onGPU("GPU-0"), withGrace(1),
				withLabels(map[string]string{"role": "worker"}))
			runPod(ctx, immediate)
			createPod(ctx, namespace, "bounded", node.Name, onGPU("GPU-0"),
				withLabels(map[string]string{"role": "bounded"}))

			Expect(env.Clientset.CoreV1().Pods(namespace).Delete(ctx, "immediate",
				metav1.DeleteOptions{GracePeriodSeconds: new(int64(1))})).To(Succeed())

			terminating := &corev1.Pod{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "immediate"}, terminating)).
				To(Succeed())

			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
				StartTime: new(metav1.NewTime(time.Now().Add(-2 * time.Minute))),
				Devices:   []v1alpha1.EntitySelector{gpu("GPU-0")}}, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			r := newDrainer(ctx, gpuKinds())

			// The deadline of the pod is its deletion, its grace period of one second, and one more second.
			deadline := terminating.DeletionTimestamp.Add(2 * time.Second)
			Eventually(func() bool { return time.Now().After(deadline) }).Should(BeTrue())

			mustPass(ctx, r, node.Name)
			Expect(gone(ctx, namespace, "immediate")).To(BeTrue())
			Expect(gone(ctx, namespace, "bounded")).To(BeFalse(), "the forced deletion is the one action of the pass")

			mustPass(ctx, r, node.Name)
			Expect(gone(ctx, namespace, "bounded")).To(BeTrue(), "the next pass deletes the pods of DeleteAfterTimeout")

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesOwnerKinds_EvictsOnlySelectedOwners
	It("with owner kinds move only the pods of the selected controllers", func(ctx SpecContext) {
		namespace := createNamespace(ctx)
		createPolicy(ctx, drainRule(v1alpha1.PodPolicy{Namespaces: []string{namespace},
			OwnerKinds: []string{"StatefulSet"}, Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		createPod(ctx, namespace, "stateful", node.Name, ownedBy("apps/v1", "StatefulSet"))
		createPod(ctx, namespace, "replicated", node.Name, ownedBy("apps/v1", "ReplicaSet"))
		createPod(ctx, namespace, "bare", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		startDrain(ctx, r, node.Name)
		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "stateful")).To(BeTrue())
		Expect(evicted(ctx, namespace, "replicated")).To(BeFalse())
		Expect(evicted(ctx, namespace, "bare")).To(BeFalse())

		endPod(ctx, namespace, "stateful")

		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		Expect(evicted(ctx, namespace, "replicated")).To(BeFalse())
		Expect(evicted(ctx, namespace, "bare")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesRelabel_ObservesNewModeAndPreservesUnmatchedPods
	// The force of NVSentinel has no counterpart: the pod that no pod policy selects does not hold up the end.
	It("move a relabelled pod in the mode of its new labels, and leave the pod that they do not select",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(namespace, 5*time.Minute))
			node := createNode(ctx, nil)
			createPod(ctx, namespace, "selected", node.Name, withLabels(map[string]string{"protected": "yes"}))
			createPod(ctx, namespace, "unmatched", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			startDrain(ctx, r, node.Name)
			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult), "the drain waits for the selected pod")
			Expect(evicted(ctx, namespace, "selected")).To(BeFalse())

			selected := &corev1.Pod{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "selected"}, selected)).
				To(Succeed())
			selected.Labels = map[string]string{"role": "worker"}
			Expect(env.Client.Update(ctx, selected)).To(Succeed())

			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, namespace, "selected")).To(BeTrue(), "the new labels select the mode Evict")

			endPod(ctx, namespace, "selected")

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			Expect(evicted(ctx, namespace, "unmatched")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/reconciler/pod_policies_integration_test.go: TestProcessEventGeneric_PodPoliciesPartialTerminationTimeout_DeletesOnlySelectedGPU
	It("of a partial drain delete a pod of the failed GPU that did not end in its grace period, and only it",
		func(ctx SpecContext) {
			namespace := createNamespace(ctx)
			createPolicy(ctx, mixedPolicies(namespace, 5*time.Minute))
			node := createNode(ctx, nil)

			pods := map[string]*corev1.Pod{
				"immediate": createPod(ctx, namespace, "immediate", node.Name, onGPU("GPU-0"), withGrace(1),
					withLabels(map[string]string{"role": "worker"})),
				"protected": createPod(ctx, namespace, "protected", node.Name, onGPU("GPU-0"),
					withLabels(map[string]string{"protected": "yes"})),
				"unmatched": createPod(ctx, namespace, "unmatched", node.Name, onGPU("GPU-0")),
				"healthy-gpu": createPod(ctx, namespace, "healthy-gpu", node.Name, onGPU("GPU-1"),
					withLabels(map[string]string{"role": "worker"})),
			}

			for _, pod := range pods {
				runPod(ctx, pod)
			}

			Expect(env.Clientset.CoreV1().Pods(namespace).Delete(ctx, "immediate",
				metav1.DeleteOptions{GracePeriodSeconds: new(int64(1))})).To(Succeed())

			terminating := &corev1.Pod{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "immediate"}, terminating)).
				To(Succeed())
			Expect(terminating.DeletionTimestamp).NotTo(BeNil())

			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			startDrain(ctx, r, node.Name)

			// The deadline of the pod is its deletion, its grace period of one second, and one more second.
			deadline := terminating.DeletionTimestamp.Add(2 * time.Second)
			Eventually(func() bool { return time.Now().After(deadline) }).Should(BeTrue())

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult), "the drain waits for the protected pod")
			Expect(gone(ctx, namespace, "immediate")).To(BeTrue())

			for _, name := range []string{"protected", "unmatched", "healthy-gpu"} {
				Expect(evicted(ctx, namespace, name)).To(BeFalse(), "pod %s must not move", name)
			}
		})
})
