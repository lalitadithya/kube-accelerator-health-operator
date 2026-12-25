package controller

import (
	"context"
	"sync/atomic"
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
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// waitingMessage is the message of Quarantined while a new quarantine waits for a circuit breaker.
const waitingMessage = "Waiting for a circuit breaker"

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

// checkErrorRule returns errorRule with the name, for the entries of the check only.
func checkErrorRule(name, check string) incidentv1alpha1.PipelineRule {
	rule := errorRule()
	rule.Name = name
	rule.Match = checkMatch(check)

	return rule
}

// breakerPolicy returns a PipelinePolicy with the rules, the first with circuitBreaker, and deletes its ConfigMap later.
func breakerPolicy(
	circuitBreaker incidentv1alpha1.CircuitBreaker,
	rules ...incidentv1alpha1.PipelineRule,
) *incidentv1alpha1.PipelinePolicy {
	return namedBreakerPolicy(uniqueName("breaker"), circuitBreaker, rules...)
}

// namedBreakerPolicy returns the policy of breakerPolicy with the name.
func namedBreakerPolicy(
	name string,
	circuitBreaker incidentv1alpha1.CircuitBreaker,
	rules ...incidentv1alpha1.PipelineRule,
) *incidentv1alpha1.PipelinePolicy {
	rules[0] = withBreaker(rules[0], circuitBreaker)
	policy := pipelinePolicy(name, rules...)
	DeferCleanup(deleteObject, breakerConfigMap(policy))

	return policy
}

// withBreaker returns rule with circuitBreaker, enabled.
func withBreaker(
	rule incidentv1alpha1.PipelineRule,
	circuitBreaker incidentv1alpha1.CircuitBreaker,
) incidentv1alpha1.PipelineRule {
	circuitBreaker.Enabled = true
	rule.CircuitBreaker = &circuitBreaker

	return rule
}

// breakerConfigMap returns the ConfigMap of the breakers of the policy, with only its name and its namespace.
func breakerConfigMap(policy *incidentv1alpha1.PipelinePolicy) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      policy.Name,
			Namespace: breakerNamespace,
		},
	}
}

// earlierConfigMap returns the ConfigMap of the breakers of the created policy, as an earlier start made it.
func earlierConfigMap(policy *incidentv1alpha1.PipelinePolicy, data map[string]string) *corev1.ConfigMap {
	configMap := breakerConfigMap(policy)
	configMap.Labels = map[string]string{breaker.ConfigMapLabel: breaker.ConfigMapLabelValue}
	configMap.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: incidentv1alpha1.GroupVersion.String(),
		Kind:       "PipelinePolicy",
		Name:       policy.Name,
		UID:        policy.UID,
	}}
	configMap.Data = data

	return configMap
}

// getBreakerConfigMap reads the ConfigMap of the breakers of the policy from the API server.
func getBreakerConfigMap(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) *corev1.ConfigMap {
	GinkgoHelper()

	configMap := breakerConfigMap(policy)
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())

	return configMap
}

// breakerState returns the state of the breaker of the first rule of the policy, from the ConfigMap of the policy.
func breakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) string {
	GinkgoHelper()

	return ruleBreakerState(ctx, policy, policy.Spec.Rules[0].Name)
}

// ruleBreakerState returns the state of the breaker of the rule of the policy, from the ConfigMap of the policy.
func ruleBreakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy, rule string) string {
	GinkgoHelper()

	return getBreakerConfigMap(ctx, policy).Data[breaker.StateKey(rule)]
}

// resetBreaker sets the state of the breaker of the first rule of the policy to CLOSED, as an operator does.
func resetBreaker(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		configMap := breakerConfigMap(policy)
		if err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap); err != nil {
			return err
		}

		configMap.Data[breaker.StateKey(policy.Spec.Rules[0].Name)] = string(breaker.StateClosed)

		return env.Client.Update(ctx, configMap)
	})).To(Succeed())
}

// failingNodes creates count nodes with the options, each with an Incident with an open entry of TestCheck.
func failingNodes(ctx context.Context, prefix string, count int, options ...func(*corev1.Node)) []string {
	GinkgoHelper()

	return checkNodes(ctx, prefix, "TestCheck", count, options...)
}

// checkNodes creates count nodes with the options, each with an Incident with an open entry of the check.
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

// nodeListCounter is a cache that counts the lists of the Nodes.
type nodeListCounter struct {
	ctrlcache.Cache

	// lists counts the lists of the Nodes.
	lists atomic.Int32
}

// List counts a list of the Nodes, and lists from the cache.
func (c *nodeListCounter) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, isNodeList := list.(*corev1.NodeList); isNodeList {
		c.lists.Add(1)
	}

	return c.Cache.List(ctx, list, opts...)
}

// expectNotQuarantined checks that the stage did not quarantine the node.
func expectNotQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	Expect(meta.IsStatusConditionTrue(getIncident(ctx, name).Status.Conditions, conditionType)).To(BeFalse())
}

// expectWaiting checks that the quarantine of the node waits for a circuit breaker.
func expectWaiting(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(quarantined(ctx, name)).To(And(
		HaveField("Status", metav1.ConditionFalse),
		HaveField("Reason", incidentv1alpha1.ReasonInProgress),
		HaveField("Message", waitingMessage),
	))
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
			expectWaiting(ctx, names[5])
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
	It("count a node from its admission, also when its Node update fails, and quarantine it after a reset",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "denied", 3)
			allow := denyUpdates(ctx, getNode(ctx, names[0]), "")

			_, err := testStage.pass(ctx, names[0])
			Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
			expectNotQuarantined(ctx, names[0])

			testStage.settle(ctx, names[1])
			Expect(getNode(ctx, names[1]).Spec.Unschedulable).To(BeTrue())

			testStage.settle(ctx, names[2])
			expectNotQuarantined(ctx, names[2])
			expectWaiting(ctx, names[2])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			allow()
			testStage.settle(ctx, names[0])
			expectNotQuarantined(ctx, names[0])
			expectWaiting(ctx, names[0])

			resetBreaker(ctx, policy)
			startStage(ctx).settle(ctx, names[0])
			expectQuarantined(ctx, names[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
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
	It("pause the new quarantines, the repairs and the releases of a TRIPPED policy, also after a restart, and go on "+
		"after a reset",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantined: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "tripped", 3)
			repaired, released, waiting := names[0], names[1], names[2]
			testStage.settle(ctx, repaired)
			testStage.settle(ctx, released)
			testStage.settle(ctx, waiting)
			expectNotQuarantined(ctx, waiting)
			expectWaiting(ctx, waiting)
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			updateNode(ctx, repaired, uncordon)
			setEntries(ctx, released, resolvedEntry(checkEntry("TestCheck", "gpu-0", true)))
			testStage.recordNoValidation(ctx, released)
			repairedIncident, releasedIncident := getIncident(ctx, repaired), getIncident(ctx, released)

			for _, paused := range []*quarantineStage{testStage, startStage(ctx)} {
				paused.settle(ctx, repaired)
				paused.settle(ctx, released)
				paused.settle(ctx, waiting)
			}

			expectNoRecord(ctx, repairedIncident)
			expectNoRecord(ctx, releasedIncident)
			Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeFalse(), "the repair waits")
			Expect(getNode(ctx, released).Spec.Unschedulable).To(BeTrue(), "the release waits")
			expectNotQuarantined(ctx, waiting)

			resetBreaker(ctx, policy)
			resumed := startStage(ctx)
			resumed.settle(ctx, repaired)
			resumed.settle(ctx, released)
			resumed.settle(ctx, waiting)

			Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeTrue())
			expectReleased(ctx, released)
			Expect(getNode(ctx, released).Spec.Unschedulable).To(BeFalse())
			expectQuarantined(ctx, waiting, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, waiting).Spec.Unschedulable).To(BeTrue())
		})

	It("pause the growth of a quarantine while its policy is TRIPPED", func(ctx context.Context) {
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
		before := getIncident(ctx, grown)
		testStage.settle(ctx, grown)

		expectNoRecord(ctx, before)
		Expect(getNode(ctx, grown).Labels).NotTo(HaveKey(extraLabel))
		expectQuarantined(ctx, grown, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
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

	DescribeTable("admit exactly the nodes of a bound with several workers, and trip at the next node",
		func(ctx context.Context, circuitBreaker incidentv1alpha1.CircuitBreaker) {
			const limit = 5

			policy := breakerPolicy(circuitBreaker, errorRule())
			createPolicies(ctx, policy)
			names := failingNodes(ctx, "workers", 4*limit)

			runController(env.Config, 8)

			Eventually(func(g Gomega) {
				for _, name := range names {
					g.Expect(quarantined(ctx, name)).NotTo(BeNil(), "node %s has no condition Quarantined", name)
				}
			}).Should(Succeed())

			cordonedNodes := 0

			for _, name := range names {
				if getNode(ctx, name).Spec.Unschedulable {
					cordonedNodes++
				}
			}

			Expect(cordonedNodes).To(Equal(limit))
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		},
		Entry("maxQuarantinedInWindow", incidentv1alpha1.CircuitBreaker{
			MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(5)),
		}),
		Entry("maxQuarantined", incidentv1alpha1.CircuitBreaker{
			MaxQuarantined: ptr.To(intstr.FromInt32(5)),
		}),
	)

	It("count, admit and reserve only the nodes that the Node rules of the match of its rule select",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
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
			expectWaiting(ctx, gpuNodes[1])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	DescribeTable("count in the pool of the breaker of a rule the nodes that the Node rules of its match select, "+
		"with each Incident rule as a match",
		func(ctx context.Context, match incidentv1alpha1.Match, admitted int) {
			rule := errorRule()
			rule.Match = match
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			testStage := newStage(ctx, breakerPolicy(circuitBreaker, rule))
			gpuNodes := failingNodes(ctx, "match-gpu", 2, inPool("gpu"))
			names := append(gpuNodes, failingNodes(ctx, "match-cpu", 2, inPool("cpu"))...)

			for _, name := range names[:admitted] {
				testStage.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			}

			testStage.settle(ctx, names[admitted])

			expectWaiting(ctx, names[admitted])
		},
		Entry(
			"all of an Incident rule and a Node rule: the pool is the 2 nodes of the Node rule",
			poolRule(gpuExpression).Match,
			1,
		),
		Entry(
			"any of an Incident rule and a Node rule: the pool is the 4 nodes, because each node can match",
			incidentv1alpha1.Match{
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
			},
			2,
		),
	)

	It("count a quarantine only in the breaker of the rule that decides it, also after a restart",
		func(ctx context.Context) {
			ruleA := withBreaker(checkErrorRule("check-a", "CheckA"), incidentv1alpha1.CircuitBreaker{
				MaxQuarantined: ptr.To(intstr.FromInt32(1)),
			})
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantined: ptr.To(intstr.FromInt32(2))}
			policy := breakerPolicy(circuitBreaker, checkErrorRule("check-b", "CheckB"), ruleA)
			testStage := newStage(ctx, policy)
			nodeA := checkNodes(ctx, "rule-a", "CheckA", 1)[0]
			nodesB := checkNodes(ctx, "rule-b", "CheckB", 3)
			testStage.settle(ctx, nodeA)
			testStage.settle(ctx, nodesB[0])
			Expect(getIncident(ctx, nodeA).Status.Quarantine.Rule).To(Equal(incidentv1alpha1.RuleName(policy.Name, "check-a")))

			restarted := startStage(ctx)
			restarted.settle(ctx, nodesB[1])
			expectQuarantined(ctx, nodesB[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, nodesB[2])

			expectWaiting(ctx, nodesB[2])
			Expect(ruleBreakerState(ctx, policy, "check-b")).To(Equal(string(breaker.StateTripped)))
			Expect(ruleBreakerState(ctx, policy, "check-a")).To(Equal(string(breaker.StateClosed)))
		})

	It("admit the quarantines of a rule with no enabled breaker, and pause them while a breaker of the policy is TRIPPED",
		func(ctx context.Context) {
			disabled := checkErrorRule("disabled", "CheckC")
			disabled.CircuitBreaker = &incidentv1alpha1.CircuitBreaker{Enabled: false}
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(
				circuitBreaker,
				checkErrorRule("limited", "CheckA"),
				disabled,
				checkErrorRule("unlimited", "CheckD"),
			)
			testStage := newStage(ctx, policy)
			disabledNodes := checkNodes(ctx, "rule-disabled", "CheckC", 2)
			limitedNodes := checkNodes(ctx, "rule-limited", "CheckA", 2)
			unlimitedNode := checkNodes(ctx, "rule-unlimited", "CheckD", 1)[0]

			for _, name := range disabledNodes {
				testStage.settle(ctx, name)
				expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			}

			testStage.settle(ctx, limitedNodes[0])
			testStage.settle(ctx, limitedNodes[1])
			expectWaiting(ctx, limitedNodes[1])

			testStage.settle(ctx, unlimitedNode)

			expectWaiting(ctx, unlimitedNode)
			Expect(getBreakerConfigMap(ctx, policy).Data).To(Equal(map[string]string{
				breaker.StateKey("limited"): string(breaker.StateTripped),
			}))
		})

	DescribeTable("refuse a policy with a circuit breaker that cannot work",
		func(ctx context.Context, rule incidentv1alpha1.PipelineRule, message string) {
			policy := pipelinePolicy(uniqueName("invalid-breaker"), rule)
			DeferCleanup(deleteObject, policy)

			err := env.Client.Create(ctx, policy)

			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "want an invalid policy, got %v", err)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry(
			"an enabled breaker with no bound",
			withBreaker(errorRule(), incidentv1alpha1.CircuitBreaker{}),
			"an enabled circuitBreaker sets at least one of maxQuarantinedInWindow and maxQuarantined",
		),
		Entry(
			"a disabled breaker with a bound",
			incidentv1alpha1.PipelineRule{
				Name:       "disabled",
				Match:      matchAll(),
				Quarantine: errorRule().Quarantine,
				CircuitBreaker: &incidentv1alpha1.CircuitBreaker{
					MaxQuarantined: ptr.To(intstr.FromInt32(1)),
				},
			},
			"a disabled circuitBreaker sets neither",
		),
		Entry(
			"an enabled breaker in a rule with no quarantine section",
			incidentv1alpha1.PipelineRule{
				Name:  "drain-only",
				Match: matchAll(),
				Drain: &incidentv1alpha1.DrainSection{},
				CircuitBreaker: &incidentv1alpha1.CircuitBreaker{
					Enabled:        true,
					MaxQuarantined: ptr.To(intstr.FromInt32(1)),
				},
			},
			"an enabled circuitBreaker needs an enabled quarantine in its rule",
		),
		Entry(
			"an enabled breaker in a rule whose quarantine is off",
			withBreaker(optOutRule("opt-out", matchAll()), incidentv1alpha1.CircuitBreaker{
				MaxQuarantined: ptr.To(intstr.FromInt32(1)),
			}),
			"an enabled circuitBreaker needs an enabled quarantine in its rule",
		),
	)

	It("count a node that a label change moves into the pool of a breaker", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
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

		expectWaiting(ctx, joined[1])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	It("refuse the quarantines of a policy with an error while the match of the rule of a breaker fails on a node",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, poolRule("node.metadata.labels['"+poolLabel+"'] == 'gpu'"))
			testStage := newStage(ctx, policy)
			unlabeled := uniqueName("failed-match-unlabeled")
			createNode(ctx, unlabeled)
			name := failingNodes(ctx, "failed-match", 1, inPool("gpu"))[0]

			_, err := testStage.pass(ctx, name)

			Expect(err).To(MatchError(ContainSubstring("the match fails on 1 of the nodes")))
			expectNotQuarantined(ctx, name)

			updateNode(ctx, unlabeled, inPool("cpu"))
			Eventually(func() error {
				_, err := testStage.pass(ctx, name)

				return err
			}).Should(Succeed())
			testStage.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		})

	It("admit with the node count of the Node informer, with no list of the Nodes", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "no-list", 4)
		counting := &nodeListCounter{Cache: testStage.informers}
		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())
		breaker.Reset()
		Expect(breaker.Load(ctx, breakerConfig(policies, counting))).To(Succeed())

		for _, name := range names[:2] {
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		testStage.settle(ctx, names[2])

		expectWaiting(ctx, names[2])
		Expect(counting.lists.Load()).To(BeZero())
	})

	It("accept a window of at most 10m", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{
			Window:                 &metav1.Duration{Duration: 10 * time.Minute},
			MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1)),
		}
		createPolicies(ctx, breakerPolicy(circuitBreaker, errorRule()))

		circuitBreaker.Window = &metav1.Duration{Duration: 10*time.Minute + time.Second}
		err := env.Client.Create(ctx, breakerPolicy(circuitBreaker, errorRule()))

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "want an invalid policy, got %v", err)
		Expect(err).To(MatchError(ContainSubstring("must be from 1s to 10m")))
	})

	It("check the breakers for the first quarantine of a node that needs no patch", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, cordonRule("gpu-errors", matchAll()))
		testStage := newStage(ctx, policy)
		first := failingNodes(ctx, "no-patch", 1)[0]
		maintained := uniqueName("no-patch-cordoned")
		createNode(ctx, maintained, cordoned)
		createIncident(ctx, maintained, checkEntry("TestCheck", "gpu-0", true))

		testStage.settle(ctx, first)
		expectQuarantined(ctx, first, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

		testStage.settle(ctx, maintained)

		expectWaiting(ctx, maintained)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	It("start each window empty after a restart, and count the quarantines that hold only for maxQuarantined",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{
				MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(2)),
				MaxQuarantined:         ptr.To(intstr.FromInt32(3)),
			}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "restart", 4)
			testStage.settle(ctx, names[0])
			testStage.settle(ctx, names[1])
			Expect(getIncident(ctx, names[0]).Status.Quarantine).To(And(
				HaveField("Policy", policy.Name),
				HaveField("Rule", incidentv1alpha1.RuleName(policy.Name, policy.Spec.Rules[0].Name)),
			))

			restarted := startStage(ctx)
			restarted.settle(ctx, names[2])
			expectQuarantined(ctx, names[2], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, names[3])
			expectNotQuarantined(ctx, names[3])
			expectWaiting(ctx, names[3])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	It("count again after a restart a quarantine whose Node update a stage made before it stopped",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "crash", 2)
			allow := denyUpdates(ctx, getIncident(ctx, names[0]), "status")

			_, err := testStage.pass(ctx, names[0])

			Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			allow()
			restarted := startStage(ctx)
			restarted.settle(ctx, names[0])
			expectQuarantined(ctx, names[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted.settle(ctx, names[1])

			expectNotQuarantined(ctx, names[1])
			expectWaiting(ctx, names[1])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestBreakerStops_IsTrippedError_StopsSteps2And3/a trip whose write of the ConfigMap failed
	It("refuse the quarantines when the write of a trip fails, and write the trip at the next admission",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			names := failingNodes(ctx, "trip-write", 3)
			testStage.settle(ctx, names[0])
			allow := denyUpdates(ctx, breakerConfigMap(policy), "")

			_, err := testStage.pass(ctx, names[1])

			Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
			expectNotQuarantined(ctx, names[1])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

			allow()
			testStage.settle(ctx, names[2])

			expectWaiting(ctx, names[2])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	It("keep the breakers of each policy apart, also after a restart",
		func(ctx context.Context) {
			prefix := uniqueName("split")
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			westPolicy := namedBreakerPolicy(prefix+"-prod", circuitBreaker, checkErrorRule("west", "CheckA"))
			circuitBreaker.MaxQuarantinedInWindow = ptr.To(intstr.FromInt32(2))
			prodWestPolicy := namedBreakerPolicy(prefix, circuitBreaker, checkErrorRule("prod-west", "CheckB"))
			testStage := newStage(ctx, westPolicy, prodWestPolicy)
			westNodes := checkNodes(ctx, "split-a", "CheckA", 3)
			prodWestNodes := checkNodes(ctx, "split-b", "CheckB", 2)

			testStage.settle(ctx, westNodes[0])
			testStage.settle(ctx, westNodes[1])
			expectWaiting(ctx, westNodes[1])
			Expect(breakerState(ctx, westPolicy)).To(Equal(string(breaker.StateTripped)))

			testStage.settle(ctx, prodWestNodes[0])
			expectQuarantined(ctx, prodWestNodes[0], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			restarted := startStage(ctx)
			restarted.settle(ctx, prodWestNodes[1])
			restarted.settle(ctx, westNodes[2])

			expectQuarantined(ctx, prodWestNodes[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			expectWaiting(ctx, westNodes[2])
			Expect(breakerState(ctx, westPolicy)).To(Equal(string(breaker.StateTripped)))
			Expect(breakerState(ctx, prodWestPolicy)).To(Equal(string(breaker.StateClosed)))
		})

	It("free the quarantined slot of a node whose Incident is gone", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantined: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		names := failingNodes(ctx, "gone-incident", 2)
		testStage.settle(ctx, names[0])

		removeIncident(ctx, names[0])
		testStage.mustPass(ctx, names[0])
		testStage.settle(ctx, names[1])

		expectQuarantined(ctx, names[1], metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	It("fail the first quarantines until the load of the breakers ends", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		testStage := newStage(ctx, policy)
		name := failingNodes(ctx, "not-loaded", 1)[0]
		breaker.Reset()

		_, err := testStage.pass(ctx, name)

		Expect(err).To(MatchError(ContainSubstring("the circuit breakers are not loaded")))
		expectNotQuarantined(ctx, name)

		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())
		Expect(breaker.Load(ctx, breakerConfig(policies, testStage.informers))).To(Succeed())

		testStage.settle(ctx, name)
		expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
	})

	It("keep only the states of the breakers of a policy in one ConfigMap with the name of the policy, which the "+
		"policy controls",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			testStage := newStage(ctx, policy)
			testStage.settle(ctx, failingNodes(ctx, "configmap", 1)[0])

			configMap := getBreakerConfigMap(ctx, policy)

			Expect(configMap.Labels).To(Equal(map[string]string{breaker.ConfigMapLabel: breaker.ConfigMapLabelValue}))
			Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
				APIVersion:         incidentv1alpha1.GroupVersion.String(),
				Kind:               "PipelinePolicy",
				Name:               policy.Name,
				UID:                policy.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(false),
			}))
			Expect(configMap.Data).To(Equal(map[string]string{
				breaker.StateKey(policy.Spec.Rules[0].Name): string(breaker.StateClosed),
			}))
		})

	It("keep the TRIPPED state of a ConfigMap from an earlier start", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		createPolicies(ctx, policy)
		tripped := map[string]string{breaker.StateKey(policy.Spec.Rules[0].Name): string(breaker.StateTripped)}
		Expect(env.Client.Create(ctx, earlierConfigMap(policy, tripped))).To(Succeed())
		testStage := startStage(ctx)
		name := failingNodes(ctx, "earlier-trip", 1)[0]

		testStage.settle(ctx, name)

		expectWaiting(ctx, name)
		Expect(getBreakerConfigMap(ctx, policy).Data).To(Equal(tripped))
	})

	It("do not load, and do not change, a ConfigMap with the name of a policy and no label or no owner",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
			policy := breakerPolicy(circuitBreaker, errorRule())
			createPolicies(ctx, policy)
			foreign := breakerConfigMap(policy)
			foreign.Data = map[string]string{"config.yaml": "kind: Settings"}
			Expect(env.Client.Create(ctx, foreign)).To(Succeed())

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			informers := startCache(ctx, healthcache.Options(policies, nil, nil, nil))
			err = breaker.Load(ctx, breakerConfig(policies, informers))

			Expect(err).To(MatchError(And(ContainSubstring(foreign.Name), ContainSubstring(breaker.ConfigMapLabel))))
			Expect(getBreakerConfigMap(ctx, policy).Data).To(Equal(foreign.Data))
		})

	It("do not load a ConfigMap with a state that is not CLOSED or TRIPPED", func(ctx context.Context) {
		circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}
		policy := breakerPolicy(circuitBreaker, errorRule())
		createPolicies(ctx, policy)
		configMap := earlierConfigMap(policy, map[string]string{breaker.StateKey(policy.Spec.Rules[0].Name): "OPEN"})
		Expect(env.Client.Create(ctx, configMap)).To(Succeed())

		policies, err := pipelinepolicy.Load(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())

		informers := startCache(ctx, healthcache.Options(policies, nil, nil, nil))
		err = breaker.Load(ctx, breakerConfig(policies, informers))

		Expect(err).To(MatchError(And(ContainSubstring(configMap.Name), ContainSubstring(`"OPEN"`))))
	})

	It("refuse the quarantines at the trip of a policy whose ConfigMap is gone, create no ConfigMap, and keep the "+
		"quarantines of the other policies",
		func(ctx context.Context) {
			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			gone := namedBreakerPolicy(uniqueName("gone"), circuitBreaker, checkErrorRule("check-a", "CheckA"))
			kept := namedBreakerPolicy(uniqueName("kept"), circuitBreaker, checkErrorRule("check-b", "CheckB"))
			testStage := newStage(ctx, gone, kept)
			goneNodes := checkNodes(ctx, "configmap-gone", "CheckA", 2)
			keptNode := checkNodes(ctx, "configmap-kept", "CheckB", 1)[0]
			testStage.settle(ctx, goneNodes[0])
			Expect(getNode(ctx, goneNodes[0]).Spec.Unschedulable).To(BeTrue())

			deleteObject(ctx, breakerConfigMap(gone))

			_, err := testStage.pass(ctx, goneNodes[1])

			Expect(err).To(MatchError(ContainSubstring("not found")))
			expectNotQuarantined(ctx, goneNodes[1])

			testStage.settle(ctx, keptNode)
			expectQuarantined(ctx, keptNode, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			err = env.Client.Get(ctx, client.ObjectKeyFromObject(breakerConfigMap(gone)), &corev1.ConfigMap{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the stage creates no ConfigMap")
		})
})
