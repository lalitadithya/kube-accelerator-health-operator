package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// breakerName is the name of the breaker of each policy of the specs.
const breakerName = "nodes"

// errorRule is the rule of the breaker specs: it taints and cordons the node of every entry.
func errorRule() incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Cordon: &incidentv1alpha1.Cordon{},
		Taint: &corev1.Taint{
			Key:    "nvidia.com/gpu-error",
			Value:  "true",
			Effect: corev1.TaintEffectNoSchedule,
		},
	}

	return sectionRule("gpu-errors", matchAll(), section)
}

// breakerPolicy returns a PipelinePolicy with the rules and circuitBreaker, and deletes its ConfigMap after the spec.
func breakerPolicy(
	circuitBreaker incidentv1alpha1.CircuitBreaker,
	rules ...incidentv1alpha1.PipelineRule,
) *incidentv1alpha1.PipelinePolicy {
	return namedBreakerPolicy(uniqueName("breaker"), circuitBreaker, rules...)
}

// namedBreakerPolicy returns the policy of breakerPolicy with the name, which orders the checks of the breakers.
func namedBreakerPolicy(
	name string,
	circuitBreaker incidentv1alpha1.CircuitBreaker,
	rules ...incidentv1alpha1.PipelineRule,
) *incidentv1alpha1.PipelinePolicy {
	circuitBreaker.Name = breakerName
	policy := pipelinePolicy(name, rules...)
	policy.Spec.CircuitBreakers = []incidentv1alpha1.CircuitBreaker{circuitBreaker}
	DeferCleanup(deleteObject, breakerConfigMap(policy))

	return policy
}

// breakerConfigMap returns the ConfigMap of the breaker of the policy, with only its name and its namespace.
func breakerConfigMap(policy *incidentv1alpha1.PipelinePolicy) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      breaker.ConfigMapName(policy.Name, breakerName),
			Namespace: breakerNamespace,
		},
	}
}

// breakerState returns the state of the breaker of the policy, from its ConfigMap.
func breakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) string {
	GinkgoHelper()

	configMap := breakerConfigMap(policy)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())

	return configMap.Data["status"]
}

// resetBreaker sets the state of the breaker of the policy to CLOSED, as an operator does before a restart.
func resetBreaker(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		configMap := breakerConfigMap(policy)
		if err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap); err != nil {
			return err
		}

		configMap.Data["status"] = string(breaker.StateClosed)

		return env.Client.Update(ctx, configMap)
	})).To(Succeed())
}

// failingNodes creates count nodes, each with an Incident with an open entry, and returns their names.
func failingNodes(ctx context.Context, prefix string, count int) []string {
	GinkgoHelper()

	names := make([]string, 0, count)
	for range count {
		name := uniqueName(prefix)
		createNode(ctx, name)
		createIncident(ctx, name, checkEntry("TestCheck", "gpu-0", true))
		names = append(names, name)
	}

	return names
}

// expectNotQuarantined checks that the stage did not quarantine the node.
func expectNotQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	Expect(meta.IsStatusConditionTrue(getIncident(ctx, name).Status.Conditions, conditionType)).To(BeFalse())
}

var _ = Describe("The circuit breakers", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerBasic
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NewRuleMatchesManyNodes_BreakerStopsAtTheThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestDoesNotTripBelowThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripsWhenAboveThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundDisabled_IgnoresCordonedCount
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage only, unchanged from previous behaviour
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up, so 1 percent of 288 is 3 not 2
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up, so 25 percent of 12 is 3
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up rather than to zero on a small fleet
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold, which disables the lookup
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/percentage only is valid
	It("stop the quarantines when a share of the nodes, rounded up, is quarantined in the window",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "basic", 9)

			for _, name := range names[:4] {
				testStage.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			}

			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

			testStage.settle(ctx, names[4])
			Expect(getNode(ctx, names[4]).Spec.Unschedulable).To(BeTrue(), "50% of 9 nodes rounds up to 5")

			testStage.settle(ctx, names[5])
			expectNotQuarantined(ctx, names[5])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerUniqueNodeTracking
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestFlappingNodeDoesNotMultiplyCount
	It("count a node that is quarantined several times in the window once", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "unique", 10)
		entry := checkEntry("TestCheck", "gpu-0", true)

		testStage.settle(ctx, names[0])

		for range 3 {
			setEntries(ctx, names[0], resolvedEntry(entry))
			testStage.recordNoValidation(ctx, names[0])
			testStage.settle(ctx, names[0])
			setEntries(ctx, names[0], entry)
			testStage.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
		}

		for _, name := range names[1:5] {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		testStage.settle(ctx, names[5])
		expectNotQuarantined(ctx, names[5])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes only, independent of fleet size
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/maxNodes only is valid
	It("count a node only after the update of its Node succeeds", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(3))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "denied", 4)
		allow := denyUpdates(ctx, getNode(ctx, names[0]), "")

		_, err := testStage.pass(ctx, names[0])
		Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
		expectNotQuarantined(ctx, names[0])

		for _, name := range names[1:3] {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		allow()
		testStage.settle(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		testStage.settle(ctx, names[3])
		expectNotQuarantined(ctx, names[3])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerSlidingWindow
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestWindowExpiryResetsCounts
	It("count only the quarantines of the window", func(ctx context.Context) {
		window := 2 * time.Second
		circuitBreaker := incidentv1alpha1.CircuitBreaker{
			Window:                 &metav1.Duration{Duration: window},
			MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%")),
		}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "window", 10)

		for _, name := range names[:4] {
			testStage.settle(ctx, name)
		}

		time.Sleep(window + time.Second)

		for _, name := range names[4:8] {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerKeepsDeletedNodeCordonWhileGPUNodesRemain
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_GPUNodeJoinsAfterZero_UsesNodeCount
	It("keep counting a quarantined node that is deleted while other nodes remain", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("100%"))}
		policy := breakerPolicy(circuitBreaker, cordonRule("gpu-errors", matchAll()))
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "deleted", 2)
		healthy := uniqueName("deleted-healthy")
		createNode(ctx, healthy)

		for _, name := range names {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		deleteNode(ctx, names[0])
		createIncident(ctx, healthy, checkEntry("TestCheck", "gpu-0", true))
		testStage.settle(ctx, healthy)

		expectNotQuarantined(ctx, healthy)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_TrippedBreaker_RunsOnlyStep1UntilReset
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestForceStateOverridesComputation
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestInitializeFromReadState
	It("stop the new quarantines while tripped, also after a restart, but not the repairs and the releases, until a reset",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "tripped", 3)
			repaired, released, waiting := names[0], names[1], names[2]
			testStage.settle(ctx, repaired)
			testStage.settle(ctx, released)
			testStage.settle(ctx, waiting)
			expectNotQuarantined(ctx, waiting)
			Expect(quarantined(ctx, waiting)).To(And(
				HaveField("Reason", incidentv1alpha1.ReasonInProgress),
				HaveField("Message", "Waiting for a circuit breaker"),
			))
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			quarantinedIncident := getIncident(ctx, repaired)
			updateNode(ctx, repaired, uncordon)
			testStage.settle(ctx, repaired)
			expectNoRecord(ctx, quarantinedIncident)
			Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeTrue())
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			setEntries(ctx, released, resolvedEntry(checkEntry("TestCheck", "gpu-0", true)))
			testStage.recordNoValidation(ctx, released)
			testStage.settle(ctx, released)
			expectReleased(ctx, released)
			Expect(getNode(ctx, released).Spec.Unschedulable).To(BeFalse())

			testStage.settle(ctx, waiting)
			expectNotQuarantined(ctx, waiting)
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			startStage(ctx).settle(ctx, waiting)
			expectNotQuarantined(ctx, waiting)

			resetBreaker(ctx, policy)
			startStage(ctx).settle(ctx, waiting)

			expectQuarantined(ctx, waiting, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, waiting).Spec.Unschedulable).To(BeTrue())
		})

	It("do not stop the growth of a quarantine while tripped", func(ctx context.Context) {
		const extraLabel = "example.com/extra-failure"

		extra := withPriority(errorRule(), 10)
		extra.Name = "extra"
		extra.Match = checkMatch("Extra")
		extra.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: extraLabel, Value: "true"}
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2))}
		policy := breakerPolicy(circuitBreaker, errorRule(), extra)
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "growth-tripped", 3)

		for _, name := range names {
			testStage.settle(ctx, name)
		}

		expectNotQuarantined(ctx, names[2])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

		grown := names[0]
		setEntries(ctx, grown, resolvedEntry(checkEntry("TestCheck", "gpu-0", true)), checkEntry("Extra", "gpu-1", true))
		testStage.settle(ctx, grown)

		incident := expectQuarantined(ctx, grown, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan.Labels).To(ConsistOf(
			incidentv1alpha1.QuarantineLabel{Key: extraLabel, Value: "true"},
		))
		Expect(incident.Status.Quarantine.ObservedGeneration).To(Equal(incident.Generation))

		node := getNode(ctx, grown)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Labels).To(HaveKeyWithValue(extraLabel, "true"))
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_StandingBoundReached_TripsOnlyOnAPassWithWork
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundReached_Trips
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundNotReached_DoesNotTrip
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute only, unchanged from previous behaviour
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_StandingBoundOnly_IsAccepted
	DescribeTable("check the quarantines that hold only for a new quarantine, and count no released node and no node "+
		"that an operator cordons",
		func(ctx context.Context, limit intstr.IntOrString) {
			policy := breakerPolicy(incidentv1alpha1.CircuitBreaker{MaxQuarantined: &limit}, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "standing", 3)
			createNode(ctx, uniqueName("standing-operator"), cordoned)
			testStage.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			testStage.mustPass(ctx, names[0])
			testStage.mustPass(ctx, names[0])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

			setEntries(ctx, names[0], resolvedEntry(checkEntry("TestCheck", "gpu-0", true)))
			testStage.recordNoValidation(ctx, names[0])
			testStage.settle(ctx, names[0])
			expectReleased(ctx, names[0])

			testStage.settle(ctx, names[1])
			Expect(getNode(ctx, names[1]).Spec.Unschedulable).To(BeTrue())

			testStage.settle(ctx, names[2])

			expectNotQuarantined(ctx, names[2])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
			Expect(getNode(ctx, names[1]).Spec.Unschedulable).To(BeTrue())
		},
		Entry("a number of nodes", intstr.FromInt32(1)),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingPercentageReached_Trips
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingPercentageNotReached_DoesNotTrip
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage tracks the fleet so a resize keeps the same share
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_StandingPercentage
		Entry("a percentage of the nodes: 25% of 4 nodes", intstr.FromString("25%")),
	)

	DescribeTable("keep their state in a ConfigMap that their PipelinePolicy controls",
		func(ctx context.Context, earlier bool) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, errorRule())

			if earlier {
				configMap := breakerConfigMap(policy)
				configMap.Data = map[string]string{"status": string(breaker.StateClosed)}
				Expect(env.Client.Create(ctx, configMap)).To(Succeed())
			}

			newStage(ctx, policy)

			configMap := breakerConfigMap(policy)
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())

			if earlier {
				Expect(configMap.OwnerReferences).To(BeEmpty())

				return
			}

			Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
				APIVersion:         incidentv1alpha1.GroupVersion.String(),
				Kind:               "PipelinePolicy",
				Name:               policy.Name,
				UID:                policy.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(false),
			}))
		},
		Entry("a ConfigMap that the stage creates", false),
		Entry("a ConfigMap from an earlier start, which keeps no owner", true),
	)

	It("do not start with a ConfigMap whose state is not CLOSED or TRIPPED", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		configMap := breakerConfigMap(policy)
		configMap.Data = map[string]string{"status": "OPEN"}
		Expect(env.Client.Create(ctx, configMap)).To(Succeed())
		createPolicies(ctx, policy)

		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())

		_, err = LoadCircuitBreakers(ctx, policies, env.Client, env.Clientset, breakerNamespace)

		Expect(err).To(MatchError(And(ContainSubstring(configMap.Name), ContainSubstring(`"OPEN"`))))
	})

	It("trip with no error when the ConfigMap of a breaker is gone, create no ConfigMap, and check the breakers of "+
		"the other policies",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			gone := namedBreakerPolicy(uniqueName("gone"), circuitBreaker, errorRule())
			kept := namedBreakerPolicy(uniqueName("kept"), circuitBreaker)
			testStage := newStage(ctx, gone, kept)
			names := failingNodes(ctx, "configmap-gone", 2)
			testStage.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			deleteObject(ctx, breakerConfigMap(gone))

			for range 2 {
				_, err := testStage.pass(ctx, names[1])
				Expect(err).NotTo(HaveOccurred())
			}

			expectNotQuarantined(ctx, names[1])
			Expect(breakerState(ctx, kept)).To(Equal(string(breaker.StateTripped)))

			err := env.Client.Get(ctx, client.ObjectKeyFromObject(breakerConfigMap(gone)), &corev1.ConfigMap{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the trip creates no ConfigMap")
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestBreakerStops_IsTrippedError_StopsSteps2And3/a trip whose write of the ConfigMap failed
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestBreakerStops_IsTrippedError_StopsSteps2And3/a failed count of the nodes
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_CordonedNodeLookupFails_ReturnsError
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_WindowBoundReachedAndCordonedLookupFails_StillTrips
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_NodeCountError_ReturnsError
	It("stop the quarantines when the API server refuses the write of the state of a breaker", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		createPolicies(ctx, policy)
		names := failingNodes(ctx, "fail-closed", 2)
		testStage := startStage(ctx)
		testStage.settle(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
		denyUpdates(ctx, breakerConfigMap(policy), "")

		_, err := testStage.pass(ctx, names[1])

		Expect(err).To(MatchError(ContainSubstring("circuit breaker")))
		expectNotQuarantined(ctx, names[1])
	})
})
