package controller

import (
	"context"
	"slices"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// errorRule is the rule of the breaker specs: it taints and cordons the node of every entry.
func errorRule() incidentv1alpha1.PipelineRule {
	policy := incidentv1alpha1.QuarantinePolicy{
		Cordon: &incidentv1alpha1.Cordon{Enabled: true},
		Taint: &corev1.Taint{
			Key:    "nvidia.com/gpu-error",
			Value:  "true",
			Effect: corev1.TaintEffectNoSchedule,
		},
	}

	return policyRule("gpu-errors", matchAll(), policy)
}

// checkErrorRule returns errorRule with the name, for the entries of the check only.
func checkErrorRule(name, check string) incidentv1alpha1.PipelineRule {
	rule := errorRule()
	rule.Name = name
	rule.Match = checkMatch(check)

	return rule
}

// breakerPolicy returns a PipelinePolicy with the rules, the first with circuitBreaker, and deletes their ConfigMaps later.
func breakerPolicy(
	circuitBreaker incidentv1alpha1.CircuitBreakerPolicy,
	rules ...incidentv1alpha1.PipelineRule,
) *incidentv1alpha1.PipelinePolicy {
	rules[0] = withBreaker(rules[0], circuitBreaker)
	for _, rule := range rules {
		DeferCleanup(deleteObject, breakerConfigMap(rule.Name))
	}

	return pipelinePolicy(uniqueName("breaker"), rules...)
}

// withBreaker returns rule with circuitBreaker, enabled.
func withBreaker(
	rule incidentv1alpha1.PipelineRule,
	circuitBreaker incidentv1alpha1.CircuitBreakerPolicy,
) incidentv1alpha1.PipelineRule {
	circuitBreaker.Enabled = true
	rule.CircuitBreaker = &circuitBreaker

	return rule
}

// breakerConfigMap returns the ConfigMap of the breaker of the rule, with only its name and its namespace.
func breakerConfigMap(rule string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      breaker.ConfigMapName(rule),
			Namespace: breakerNamespace,
		},
	}
}

// getBreakerConfigMap reads the ConfigMap of the breaker of the rule from the API server.
func getBreakerConfigMap(ctx context.Context, rule string) *corev1.ConfigMap {
	GinkgoHelper()

	configMap := breakerConfigMap(rule)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())

	return configMap
}

// breakerState returns the state of the breaker of the first rule of the policy, from its ConfigMap.
func breakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) string {
	GinkgoHelper()

	return ruleBreakerState(ctx, policy.Spec.Rules[0].Name)
}

// ruleBreakerState returns the state of the breaker of the rule, from its ConfigMap.
func ruleBreakerState(ctx context.Context, rule string) string {
	GinkgoHelper()

	return getBreakerConfigMap(ctx, rule).Data[breaker.StateKey]
}

// resetBreaker sets the state of the breaker of the first rule of the policy to CLOSED, as an operator does.
func resetBreaker(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		configMap := breakerConfigMap(policy.Spec.Rules[0].Name)
		if err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap); err != nil {
			return err
		}

		configMap.Data[breaker.StateKey] = string(breaker.StateClosed)

		return env.Client.Update(ctx, configMap)
	})).To(Succeed())
}

// failingNodes creates count nodes with the options, each with an Incident with an unresolved entry of TestCheck.
func failingNodes(ctx context.Context, prefix string, count int, options ...func(*corev1.Node)) []string {
	GinkgoHelper()

	return checkNodes(ctx, prefix, "TestCheck", count, options...)
}

// checkNodes creates count nodes with the options, each with an Incident with an unresolved entry of the check.
func checkNodes(ctx context.Context, prefix, check string, count int, options ...func(*corev1.Node)) []string {
	GinkgoHelper()

	names := make([]string, 0, count)
	for range count {
		name := uniqueName(prefix)
		createNode(ctx, name, options...)
		createIncident(ctx, name, checkEntry(check, "gpu-0", true))
		names = append(names, name)
	}

	return names
}

// poolLabel is the label of the pool of a node in the breaker specs.
const poolLabel = "example.com/pool"

// inPool returns an option that sets the pool label of a Node to pool.
func inPool(pool string) func(*corev1.Node) {
	return withLabels(map[string]string{poolLabel: pool})
}

// gpuExpression is the expression of a Node rule that selects the nodes with the pool label gpu, and fails on none.
const gpuExpression = "'" + poolLabel + "' in node.metadata.labels && node.metadata.labels['" + poolLabel + "'] == 'gpu'"

// poolRule returns errorRule for the entries of each Node that the Node rule expression selects.
func poolRule(expression string) incidentv1alpha1.PipelineRule {
	rule := errorRule()
	rule.Name = "pool"
	rule.Match = incidentv1alpha1.Match{
		All: []incidentv1alpha1.Rule{
			{
				Kind:       incidentv1alpha1.RuleKindIncident,
				Expression: "true",
			},
			{
				Kind:       incidentv1alpha1.RuleKindNode,
				Expression: expression,
			},
		},
	}

	return rule
}

// expectNotQuarantined checks that the stage did not quarantine the node.
func expectNotQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	Expect(meta.IsStatusConditionTrue(getIncident(ctx, name).Status.Conditions, conditionType)).To(BeFalse())
}

// cordonedNodes returns the number of the nodes of names with a cordon.
func cordonedNodes(ctx context.Context, names []string) int {
	GinkgoHelper()

	cordoned := 0

	for _, name := range names {
		if getNode(ctx, name).Spec.Unschedulable {
			cordoned++
		}
	}

	return cordoned
}

// expectRefused checks that the stage wrote no plan and no condition Quarantined in the Incident of the node.
func expectRefused(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)

	Expect(incident.Status.Quarantine).To(BeNil(), "a refused quarantine writes no plan")
	Expect(meta.FindStatusCondition(incident.Status.Conditions, conditionType)).To(BeNil(), "and no condition")
}

var _ = Describe("The circuit breakers", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerBasic
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NewRuleMatchesManyNodes_BreakerStopsAtTheThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestDoesNotTripBelowThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripsWhenAboveThreshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundDisabled_IgnoresCordonedCount
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage only, unchanged from previous behaviour
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up, so 1 percent of 288 is 3 not 2
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold, which disables the lookup
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/percentage only is valid
	It("stop the quarantines when a share of the nodes, rounded up, is quarantined in the longest window of 10m",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{
				Window:                 &metav1.Duration{Duration: 10 * time.Minute},
				MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%")),
			}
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
			expectRefused(ctx, names[5])

			configMap := &corev1.ConfigMap{}
			key := client.ObjectKey{Namespace: breakerNamespace, Name: "circuit-breaker-gpu-errors"}
			Expect(env.Client.Get(ctx, key, configMap)).To(Succeed(), "the ConfigMap of a breaker has the name of its rule")
			Expect(configMap.Labels).To(Equal(map[string]string{
				incidentv1alpha1.CircuitBreakerLabel: incidentv1alpha1.CircuitBreakerLabelValue,
			}))
			Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
				APIVersion:         incidentv1alpha1.GroupVersion.String(),
				Kind:               "PipelinePolicy",
				Name:               policy.Name,
				UID:                policy.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(false),
			}), "the policy of the rule controls the ConfigMap")
			Expect(configMap.Data).To(Equal(map[string]string{
				breaker.StateKey: string(breaker.StateTripped),
			}), "the ConfigMap keeps only the state of the breaker")
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerUniqueNodeTracking
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestFlappingNodeDoesNotMultiplyCount
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MixedHealthyUnhealthyFlapping
	It("count a node that is quarantined several times in the window once", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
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
	It("count a node from its admission, also when its Node update fails, and quarantine it after a reset",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "denied", 3)
			allow := denyUpdates(ctx, getNode(ctx, names[0]), "")

			_, err := testStage.reconcileOnce(ctx, names[0])
			Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
			expectNotQuarantined(ctx, names[0])

			testStage.settle(ctx, names[1])
			Expect(getNode(ctx, names[1]).Spec.Unschedulable).To(BeTrue())

			testStage.settle(ctx, names[2])
			expectNotQuarantined(ctx, names[2])
			expectRefused(ctx, names[2])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			allow()
			failed := getIncident(ctx, names[0])
			testStage.settle(ctx, names[0])
			expectNotQuarantined(ctx, names[0])
			expectNoRecord(ctx, failed)

			resetBreaker(ctx, policy)
			startStage(ctx).settle(ctx, names[0])
			expectQuarantined(ctx, names[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerSlidingWindow
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestWindowExpiryResetsCounts
	It("count only the quarantines of the window", func(ctx context.Context) {
		window := 2 * time.Second
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{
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
	It("keep counting a quarantined node that is deleted while other nodes remain", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("100%"))}
		policy := breakerPolicy(circuitBreaker, cordonRule("gpu-errors", matchAll()))
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "deleted", 2)
		resolved := uniqueName("deleted-resolved")
		createNode(ctx, resolved)

		for _, name := range names {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		deleteNode(ctx, names[0])
		createIncident(ctx, resolved, checkEntry("TestCheck", "gpu-0", true))
		testStage.settle(ctx, resolved)

		expectNotQuarantined(ctx, resolved)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_TrippedBreaker_RunsOnlyStep1UntilReset
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestForceStateOverridesComputation
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestInitializeFromReadState
	It("pause the new quarantines, the repairs and the unquarantines of a TRIPPED rule, also after a restart, and go on "+
		"after a reset",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantined: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "tripped", 3)
			repaired, unquarantined, waiting := names[0], names[1], names[2]
			testStage.settle(ctx, repaired)
			testStage.settle(ctx, unquarantined)
			testStage.settle(ctx, waiting)
			expectNotQuarantined(ctx, waiting)
			expectRefused(ctx, waiting)
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			updateNode(ctx, repaired, uncordon)
			setEntries(ctx, unquarantined, resolvedEntry(checkEntry("TestCheck", "gpu-0", true)))
			testStage.recordNoValidation(ctx, unquarantined)
			repairedIncident, unquarantinedIncident := getIncident(ctx, repaired), getIncident(ctx, unquarantined)

			for _, paused := range []*quarantineStage{testStage, startStage(ctx)} {
				paused.settle(ctx, repaired)
				paused.settle(ctx, unquarantined)
				paused.settle(ctx, waiting)
			}

			expectNoRecord(ctx, repairedIncident)
			expectNoRecord(ctx, unquarantinedIncident)
			Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeFalse(), "the repair waits")
			Expect(getNode(ctx, unquarantined).Spec.Unschedulable).To(BeTrue(), "the unquarantine waits")
			expectNotQuarantined(ctx, waiting)

			resetBreaker(ctx, policy)
			resumed := startStage(ctx)
			resumed.settle(ctx, repaired)
			resumed.settle(ctx, unquarantined)
			resumed.settle(ctx, waiting)

			Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeTrue())
			expectUnquarantined(ctx, unquarantined)
			Expect(getNode(ctx, unquarantined).Spec.Unschedulable).To(BeFalse())
			expectQuarantined(ctx, waiting, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, waiting).Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_StandingBoundReached_TripsOnlyOnAPassWithWork
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundReached_Trips
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundNotReached_DoesNotTrip
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute only, unchanged from previous behaviour
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_StandingBoundOnly_IsAccepted
	DescribeTable("check the quarantines that hold only for a new quarantine, and count no unquarantined node and no "+
		"nodethat an operator cordons",
		func(ctx context.Context, limit intstr.IntOrString) {
			policy := breakerPolicy(incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantined: &limit}, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "standing", 3)
			createNode(ctx, uniqueName("standing-operator"), cordoned)
			testStage.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			testStage.mustReconcile(ctx, names[0])
			testStage.mustReconcile(ctx, names[0])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

			setEntries(ctx, names[0], resolvedEntry(checkEntry("TestCheck", "gpu-0", true)))
			testStage.recordNoValidation(ctx, names[0])
			testStage.settle(ctx, names[0])
			expectUnquarantined(ctx, names[0])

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

	It("admit exactly the nodes of a bound with several workers, and trip at the next node",
		func(ctx context.Context) {
			const limit = 5

			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(limit))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			createPolicies(ctx, policy)
			names := failingNodes(ctx, "workers", 4*limit)

			runController(8)

			Eventually(func(g Gomega) {
				configMap := breakerConfigMap(policy.Spec.Rules[0].Name)
				g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
				g.Expect(configMap.Data).To(HaveKeyWithValue(breaker.StateKey, string(breaker.StateTripped)))
				g.Expect(cordonedNodes(ctx, names)).To(Equal(limit))
			}).Should(Succeed())

			Consistently(cordonedNodes).
				WithArguments(ctx, names).
				WithTimeout(time.Second).
				Should(Equal(limit), "the trip admits no later node")
		})

	It("count, admit and reserve only the nodes that the Node rules of the match of its rule select",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, withPriority(poolRule(gpuExpression), 10), errorRule())
			testStage := newStage(ctx, policy)
			otherNodes := failingNodes(ctx, "pool-other", 6)
			gpuNodes := failingNodes(ctx, "pool-gpu", 2, inPool("gpu"))

			for _, name := range otherNodes {
				testStage.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			}

			testStage.settle(ctx, gpuNodes[0])
			Expect(getNode(ctx, gpuNodes[0]).Spec.Unschedulable).To(BeTrue(), "half of the 2 nodes of the pool is 1 node")

			testStage.settle(ctx, gpuNodes[1])

			expectNotQuarantined(ctx, gpuNodes[1])
			expectRefused(ctx, gpuNodes[1])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	It("count in the pool of the breaker of a rule all the nodes when its match is any of an Incident rule and a "+
		"Node rule, because each node can match",
		func(ctx context.Context) {
			const admitted = 2

			rule := errorRule()
			rule.Match = incidentv1alpha1.Match{
				Any: []incidentv1alpha1.Rule{
					{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: checkExpression("TestCheck"),
					},
					{
						Kind:       incidentv1alpha1.RuleKindNode,
						Expression: gpuExpression,
					},
				},
			}
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			testStage := newStage(ctx, breakerPolicy(circuitBreaker, rule))
			gpuNodes := failingNodes(ctx, "match-gpu", 2, inPool("gpu"))
			names := append(gpuNodes, failingNodes(ctx, "match-cpu", 2, inPool("cpu"))...)

			for _, name := range names[:admitted] {
				testStage.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			}

			testStage.settle(ctx, names[admitted])

			expectRefused(ctx, names[admitted])
		})

	It("count a quarantine only in the breaker of the rule that decides it, also after a restart",
		func(ctx context.Context) {
			ruleA := withBreaker(checkErrorRule("check-a", "CheckA"), incidentv1alpha1.CircuitBreakerPolicy{
				MaxQuarantined: ptr.To(intstr.FromInt32(1)),
			})
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantined: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, checkErrorRule("check-b", "CheckB"), ruleA)
			testStage := newStage(ctx, policy)
			nodeA := checkNodes(ctx, "rule-a", "CheckA", 1)[0]
			nodesB := checkNodes(ctx, "rule-b", "CheckB", 3)
			testStage.settle(ctx, nodeA)
			testStage.settle(ctx, nodesB[0])
			Expect(getIncident(ctx, nodeA).Status.Quarantine.Rule).To(Equal("check-a"))

			restarted := startStage(ctx)
			restarted.settle(ctx, nodesB[1])
			expectQuarantined(ctx, nodesB[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, nodesB[2])

			expectRefused(ctx, nodesB[2])
			Expect(ruleBreakerState(ctx, "check-b")).To(Equal(string(breaker.StateTripped)))
			Expect(ruleBreakerState(ctx, "check-a")).To(Equal(string(breaker.StateClosed)))
		})

	It("admit the quarantines of the other rules of the policy while the breaker of a rule is TRIPPED, and keep no "+
		"ConfigMap for a rule with no enabled breaker",
		func(ctx context.Context) {
			limited := withBreaker(checkErrorRule("limited", "CheckA"), incidentv1alpha1.CircuitBreakerPolicy{
				MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1)),
			})
			disabled := checkErrorRule("disabled", "CheckC")
			disabled.CircuitBreaker = &incidentv1alpha1.CircuitBreakerPolicy{Enabled: false}
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(
				circuitBreaker,
				checkErrorRule("admitted", "CheckB"),
				limited,
				disabled,
				checkErrorRule("unlimited", "CheckD"),
			)
			testStage := newStage(ctx, policy)
			limitedNodes := checkNodes(ctx, "rule-limited", "CheckA", 2)
			admittedNodes := checkNodes(ctx, "rule-admitted", "CheckB", 1)
			disabledNodes := checkNodes(ctx, "rule-disabled", "CheckC", 2)
			unlimitedNodes := checkNodes(ctx, "rule-unlimited", "CheckD", 1)

			testStage.settle(ctx, limitedNodes[0])
			testStage.settle(ctx, limitedNodes[1])
			expectRefused(ctx, limitedNodes[1])
			Expect(ruleBreakerState(ctx, "limited")).To(Equal(string(breaker.StateTripped)))

			for _, name := range slices.Concat(admittedNodes, disabledNodes, unlimitedNodes) {
				testStage.settle(ctx, name)
				expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			}

			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
			err := env.Client.Get(ctx, client.ObjectKeyFromObject(breakerConfigMap("disabled")), &corev1.ConfigMap{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a rule with no enabled breaker has no ConfigMap: %v", err)
		})

	It("count a node that a label change moves into the pool of a breaker", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, poolRule(gpuExpression))
		testStage := newStage(ctx, policy)
		gpuNode := failingNodes(ctx, "joined-gpu", 1, inPool("gpu"))[0]
		joined := failingNodes(ctx, "joined", 2, inPool("cpu"))

		for _, name := range joined {
			updateNode(ctx, name, inPool("gpu"))
		}

		testStage.settle(ctx, gpuNode)
		testStage.settle(ctx, joined[0])
		Expect(getNode(ctx, joined[0]).Spec.Unschedulable).To(BeTrue(), "half of the 3 nodes of the pool rounds up to 2")

		testStage.settle(ctx, joined[1])

		expectRefused(ctx, joined[1])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	It("refuse the quarantines of a policy with an error while the match of the rule of a breaker fails on a node",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, poolRule("node.metadata.labels['"+poolLabel+"'] == 'gpu'"))
			testStage := newStage(ctx, policy)
			unlabeled := uniqueName("failed-match-unlabeled")
			createNode(ctx, unlabeled)
			name := failingNodes(ctx, "failed-match", 1, inPool("gpu"))[0]

			_, err := testStage.reconcileOnce(ctx, name)

			Expect(err).To(MatchError(ContainSubstring("the match fails on 1 of the nodes")))
			expectNotQuarantined(ctx, name)

			updateNode(ctx, unlabeled, inPool("cpu"))
			Eventually(func() error {
				_, err := testStage.reconcileOnce(ctx, name)

				return err
			}).Should(Succeed())
			testStage.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		})

	It("check the breakers for the first quarantine of a node that needs no patch", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, cordonRule("gpu-errors", matchAll()))
		testStage := newStage(ctx, policy)
		first := failingNodes(ctx, "no-patch", 1)[0]
		maintained := uniqueName("no-patch-cordoned")
		createNode(ctx, maintained, cordoned)
		createIncident(ctx, maintained, checkEntry("TestCheck", "gpu-0", true))

		testStage.settle(ctx, first)
		expectQuarantined(ctx, first, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

		testStage.settle(ctx, maintained)

		expectRefused(ctx, maintained)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	It("start each window empty after a restart, and count the quarantines that hold only for maxQuarantined",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{
				MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2)),
				MaxQuarantined:         ptr.To(intstr.FromInt32(3)),
			}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "restart", 4)
			testStage.settle(ctx, names[0])
			testStage.settle(ctx, names[1])
			Expect(getIncident(ctx, names[0]).Status.Quarantine.Rule).To(Equal(policy.Spec.Rules[0].Name))

			restarted := startStage(ctx)
			restarted.settle(ctx, names[2])
			expectQuarantined(ctx, names[2], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, names[3])
			expectNotQuarantined(ctx, names[3])
			expectRefused(ctx, names[3])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterStartNodeUpdate_RecordsTheSessionOnce
	It("count again after a restart a quarantine whose Node update a stage made before it stopped",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "crash", 2)
			allow := denyUpdates(ctx, getIncident(ctx, names[0]), "status")

			_, err := testStage.reconcileOnce(ctx, names[0])

			Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			allow()
			restarted := startStage(ctx)
			restarted.settle(ctx, names[0])
			expectQuarantined(ctx, names[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, names[1])

			expectNotQuarantined(ctx, names[1])
			expectRefused(ctx, names[1])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	It("keep the breakers of the rules of two policies apart, also after a restart",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			westPolicy := breakerPolicy(circuitBreaker, checkErrorRule("west", "CheckA"))
			circuitBreaker.MaxQuarantinedInWindow = ptr.To(intstr.FromInt32(2))
			eastPolicy := breakerPolicy(circuitBreaker, checkErrorRule("east", "CheckB"))
			testStage := newStage(ctx, westPolicy, eastPolicy)
			westNodes := checkNodes(ctx, "split-west", "CheckA", 3)
			eastNodes := checkNodes(ctx, "split-east", "CheckB", 2)

			testStage.settle(ctx, westNodes[0])
			testStage.settle(ctx, westNodes[1])
			expectRefused(ctx, westNodes[1])
			Expect(breakerState(ctx, westPolicy)).To(Equal(string(breaker.StateTripped)))

			testStage.settle(ctx, eastNodes[0])
			expectQuarantined(ctx, eastNodes[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted := startStage(ctx)
			restarted.settle(ctx, eastNodes[1])
			restarted.settle(ctx, westNodes[2])

			expectQuarantined(ctx, eastNodes[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			expectRefused(ctx, westNodes[2])
			Expect(breakerState(ctx, westPolicy)).To(Equal(string(breaker.StateTripped)))
			Expect(breakerState(ctx, eastPolicy)).To(Equal(string(breaker.StateClosed)))
		})

	It("free the quarantined slot of a node whose Incident is gone", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantined: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "gone-incident", 2)
		testStage.settle(ctx, names[0])

		removeIncident(ctx, names[0])
		testStage.mustReconcile(ctx, names[0])
		testStage.settle(ctx, names[1])

		expectQuarantined(ctx, names[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	It("do not load, and do not change, a ConfigMap with the name of the breaker of a rule and no label or no owner",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreakerPolicy{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			createPolicies(ctx, policy)
			foreign := breakerConfigMap(policy.Spec.Rules[0].Name)
			foreign.Data = map[string]string{"config.yaml": "kind: Settings"}
			Expect(env.Client.Create(ctx, foreign)).To(Succeed())

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			informers := startCache(ctx, healthcache.Options(policies, nil, &readiness.Criteria{}, nil))
			err = breaker.Load(ctx, breakerConfig(policies, informers))

			Expect(err).To(MatchError(And(
				ContainSubstring(foreign.Name),
				ContainSubstring(incidentv1alpha1.CircuitBreakerLabel),
			)))
			Expect(getBreakerConfigMap(ctx, policy.Spec.Rules[0].Name).Data).To(Equal(foreign.Data))
		})
})
