package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// The specs of the circuit breakers in the passes of the stage. A breaker counts all the nodes of the cluster, so each
// spec counts the nodes that it creates. An operator resets a breaker: the status CLOSED in its ConfigMap, and a
// restart of the controller.

const breakerName = "nodes"

// errorRule is the rule of the breaker specs: it taints and cordons the node of every failure.
func errorRule() v1alpha1.QuarantineRule {
	return v1alpha1.QuarantineRule{Name: "gpu-errors", Match: matchAll(), Cordon: true,
		Taint: &corev1.Taint{Key: "nvidia.com/gpu-error", Value: "true", Effect: corev1.TaintEffectNoSchedule}}
}

// breakerPolicy returns a QuarantinePolicy with the rules and a breaker, and deletes the ConfigMap of the breaker when
// the spec ends.
func breakerPolicy(cb v1alpha1.CircuitBreaker, rules ...v1alpha1.QuarantineRule) *v1alpha1.QuarantinePolicy {
	return namedBreakerPolicy(uniqueName("breaker"), cb, rules...)
}

// namedBreakerPolicy returns the policy of breakerPolicy with the name. The stage checks the breakers in the order of
// the names of their policies.
func namedBreakerPolicy(name string, cb v1alpha1.CircuitBreaker,
	rules ...v1alpha1.QuarantineRule) *v1alpha1.QuarantinePolicy {
	cb.Name = breakerName
	policy := quarantinePolicy(name, rules...)
	policy.Spec.CircuitBreakers = []v1alpha1.CircuitBreaker{cb}
	DeferCleanup(deleteObject, breakerConfigMap(policy))

	return policy
}

// breakerConfigMap returns the ConfigMap of the breaker of the policy, with only its name and its namespace.
func breakerConfigMap(policy *v1alpha1.QuarantinePolicy) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: ConfigMapName(policy.Name, breakerName), Namespace: breakerNamespace}}
}

func nodes(count intstr.IntOrString) *intstr.IntOrString {
	return &count
}

// breakerState returns the state of the breaker of the policy, from its ConfigMap.
func breakerState(ctx context.Context, policy *v1alpha1.QuarantinePolicy) string {
	GinkgoHelper()

	cm := &corev1.ConfigMap{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: breakerNamespace,
		Name: ConfigMapName(policy.Name, breakerName)}, cm)).To(Succeed())

	return cm.Data["status"]
}

// resetBreaker sets the state of the breaker of the policy to CLOSED, as an operator does before a restart.
func resetBreaker(ctx context.Context, policy *v1alpha1.QuarantinePolicy) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm := &corev1.ConfigMap{}
		if err := env.Client.Get(ctx, client.ObjectKey{Namespace: breakerNamespace,
			Name: ConfigMapName(policy.Name, breakerName)}, cm); err != nil {
			return err
		}

		cm.Data["status"] = string(breaker.StateClosed)

		return env.Client.Update(ctx, cm)
	})).To(Succeed())
}

// failingNodes creates count nodes, each with an Incident with an open failure, and returns their names.
func failingNodes(ctx context.Context, prefix string, count int) []string {
	GinkgoHelper()

	names := make([]string, 0, count)
	for i := range count {
		name := uniqueName(fmt.Sprintf("%s-%d", prefix, i))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("TestCheck", "gpu-0", true))
		names = append(names, name)
	}

	return names
}

// expectNotQuarantined checks that the stage did not quarantine the node.
func expectNotQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	Expect(v1alpha1.QuarantineHolds(getIncident(ctx, name).Status.Conditions)).To(BeFalse())
}

var _ = Describe("The circuit breakers", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerBasic
	It("stop the quarantines when a share of the nodes is quarantined in the window", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))},
			errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "basic", 10)

		for _, name := range names[:4] {
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		s.settle(ctx, names[4])
		Expect(getNode(ctx, names[4]).Spec.Unschedulable).To(BeTrue())

		s.settle(ctx, names[5])
		expectNotQuarantined(ctx, names[5])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerUniqueNodeTracking
	It("count a node that is quarantined several times in the window once", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))},
			errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "unique", 10)
		failure := checkFailure("TestCheck", "gpu-0", true)

		s.settle(ctx, names[0])
		for range 3 {
			setFailures(ctx, names[0], resolvedFailure(failure))
			s.recordNoValidation(ctx, names[0])
			s.settle(ctx, names[0])
			setFailures(ctx, names[0], failure)
			s.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
		}

		for _, name := range names[1:5] {
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		s.settle(ctx, names[5])
		expectNotQuarantined(ctx, names[5])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerSlidingWindow
	It("count only the quarantines of the window", func(ctx context.Context) {
		// A breaker of the stage stays TRIPPED until a reset. Thus the spec checks that the quarantines that leave the
		// window no longer count.
		window := 2 * time.Second
		policy := breakerPolicy(v1alpha1.CircuitBreaker{Window: &metav1.Duration{Duration: window},
			MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))}, errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "window", 10)

		for _, name := range names[:4] {
			s.settle(ctx, name)
		}

		time.Sleep(window + time.Second)

		for _, name := range names[4:8] {
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerKeepsDeletedNodeCordonWhileGPUNodesRemain
	It("keep counting a quarantined node that is deleted while other nodes remain", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromString("100%"))},
			cordonRule("gpu-errors", matchAll()))
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "deleted", 2)
		healthy := uniqueName("deleted-healthy")
		createNode(ctx, healthy)

		for _, name := range names {
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		}

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		deleteNode(ctx, names[0])
		createIncident(ctx, healthy, checkFailure("TestCheck", "gpu-0", true))
		s.settle(ctx, healthy)

		expectNotQuarantined(ctx, healthy)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CircuitBreakerForgetsDeletedNode
	// BUG: a breaker counts the quarantine of a deleted node while the quarantine is in the window. Thus the
	// replacement of the only node trips the breaker at its first quarantine. fault-quarantine forgets the cordons of
	// the deleted nodes when the last GPU node goes (ForgetDeletedNodes). Needed: ForgetDeletedNodes in the breaker,
	// which the controller calls when the last Node goes.
	PIt("forget the quarantine of a deleted node once no node remains", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))},
			cordonRule("gpu-errors", matchAll()))
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "forget", 1)
		s.settle(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

		deleteNode(ctx, names[0])
		replacement := failingNodes(ctx, "forget-replacement", 1)
		s.settle(ctx, replacement[0])

		Expect(getNode(ctx, replacement[0]).Spec.Unschedulable).To(BeTrue())
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_TrippedBreaker_RunsOnlyStep1UntilReset
	// Step 1 of fault-quarantine cancels the quarantines while tripped. Here step 1 applies the quarantines again.
	It("stop the quarantines and the releases while tripped, but not the repairs, until a reset", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(2))},
			errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "tripped", 3)
		repaired, released, waiting := names[0], names[1], names[2]
		s.settle(ctx, repaired)
		s.settle(ctx, released)
		s.settle(ctx, waiting)
		expectNotQuarantined(ctx, waiting)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

		quarantinedIncident := getIncident(ctx, repaired)
		updateNode(ctx, repaired, uncordon)
		s.settle(ctx, repaired)
		expectNoRecord(ctx, quarantinedIncident)
		Expect(getNode(ctx, repaired).Spec.Unschedulable).To(BeTrue())
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

		setFailures(ctx, released, resolvedFailure(checkFailure("TestCheck", "gpu-0", true)))
		s.recordNoValidation(ctx, released)
		s.settle(ctx, released)
		expectQuarantined(ctx, released, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(getNode(ctx, released).Spec.Unschedulable).To(BeTrue())

		resetBreaker(ctx, policy)
		restarted := startStage(ctx)
		restarted.settle(ctx, released)
		restarted.settle(ctx, waiting)

		expectReleased(ctx, released)
		Expect(getNode(ctx, released).Spec.Unschedulable).To(BeFalse())
		expectQuarantined(ctx, waiting, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(getNode(ctx, waiting).Spec.Unschedulable).To(BeTrue())
	})

	It("stop the growth of a quarantine while tripped: the Node keeps its quarantine, and the status does not change",
		func(ctx context.Context) {
			const extraLabel = "example.com/extra-failure"

			policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(2))},
				errorRule(), labelRule("extra", checkMatch("Extra"), extraLabel, "true"))
			s := newStage(ctx, policy)
			names := failingNodes(ctx, "growth-tripped", 3)
			for _, name := range names {
				s.settle(ctx, name)
			}

			expectNotQuarantined(ctx, names[2])
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

			grown := names[0]
			quarantined := getIncident(ctx, grown)
			setFailures(ctx, grown, checkFailure("TestCheck", "gpu-0", true), checkFailure("Extra", "gpu-1", true))
			s.settle(ctx, grown)

			// The format: the repair applies only the recorded quarantine, never the growth that the breaker stops.
			incident := getIncident(ctx, grown)
			Expect(incident.Status.Quarantine).To(Equal(quarantined.Status.Quarantine))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(Equal(
				meta.FindStatusCondition(quarantined.Status.Conditions, v1alpha1.ConditionQuarantined)))

			node := getNode(ctx, grown)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Labels).NotTo(HaveKey(extraLabel))
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_NewRuleMatchesManyNodes_BreakerStopsAtTheThreshold
	It("stop at their limit the quarantines of a new rule that matches the failures of many nodes after a restart",
		func(ctx context.Context) {
			earlier := quarantinePolicy(uniqueName("gpu"), cordonRule("other-check", checkMatch("OtherCheck")))
			s := newStage(ctx, earlier)
			names := failingNodes(ctx, "new-rule", 10)
			for _, name := range names {
				s.settle(ctx, name)
				expectNotQuarantined(ctx, name)
			}

			deleteObject(ctx, earlier)
			createPolicies(ctx, breakerPolicy(v1alpha1.CircuitBreaker{
				MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))}, errorRule()))
			restarted := startStage(ctx)
			for _, name := range names {
				restarted.settle(ctx, name)
			}

			quarantinedNodes := 0
			for _, name := range names {
				if getNode(ctx, name).Spec.Unschedulable {
					quarantinedNodes++
				}
			}

			Expect(quarantinedNodes).To(Equal(5))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_StandingBoundReached_TripsOnlyOnAPassWithWork
	It("check the number of quarantined nodes only in a pass that changes a quarantine", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantined: nodes(intstr.FromInt32(1))}, errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "standing", 2)
		s.settle(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

		// Passes with no change to a quarantine do not check the breaker.
		s.mustPass(ctx, names[0])
		s.mustPass(ctx, names[0])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))

		// The release checks it, and one quarantined node reaches the limit.
		setFailures(ctx, names[0], resolvedFailure(checkFailure("TestCheck", "gpu-0", true)))
		s.recordNoValidation(ctx, names[0])
		s.settle(ctx, names[0])

		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
	})

	DescribeTable("keep their state in a ConfigMap that their QuarantinePolicy controls",
		func(ctx context.Context, earlier bool) {
			policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromString("50%"))},
				errorRule())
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

			// envtest runs no garbage collector, so the spec checks the reference.
			Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
				APIVersion:         v1alpha1.GroupVersion.String(),
				Kind:               "QuarantinePolicy",
				Name:               policy.Name,
				UID:                policy.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(false),
			}))
		},
		Entry("a ConfigMap that the stage creates", false),
		Entry("a ConfigMap from an earlier start, which keeps no owner", true),
	)

	It("do not stop the deletion step while TRIPPED", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(2))},
			errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "deleted-tripped", 3)
		for _, name := range names {
			s.settle(ctx, name)
		}

		expectNotQuarantined(ctx, names[2])
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

		deleteIncident(ctx, names[0])
		s.settle(ctx, names[0])

		expectGone(ctx, names[0])
		node := getNode(ctx, names[0])
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	It("are not checked by the deletion step", func(ctx context.Context) {
		// One quarantined node reaches the limit of the breaker. A release checks the breaker, and trips it.
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantined: nodes(intstr.FromInt32(1))}, errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "deleted-standing", 1)
		s.settle(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

		deleteIncident(ctx, names[0])
		s.settle(ctx, names[0])

		expectGone(ctx, names[0])
		Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeFalse())
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	It("trip with no error when the ConfigMap of a breaker is gone, and check the breakers of the other policies",
		func(ctx context.Context) {
			// The garbage collector deletes the ConfigMap with its policy, and the stage keeps the policy until it
			// restarts. The stage checks the breaker of the policy gone-... before the breaker of kept-....
			limit := v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(1))}
			gone := namedBreakerPolicy(uniqueName("gone"), limit, errorRule())
			kept := namedBreakerPolicy(uniqueName("kept"), limit)
			s := newStage(ctx, gone, kept)
			names := failingNodes(ctx, "configmap-gone", 2)
			s.settle(ctx, names[0])
			Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())

			deleteObject(ctx, breakerConfigMap(gone))

			for range 2 {
				_, err := s.pass(ctx, names[1])
				Expect(err).NotTo(HaveOccurred())
			}

			expectNotQuarantined(ctx, names[1])
			Expect(breakerState(ctx, kept)).To(Equal(string(breaker.StateTripped)))
		})

	DescribeTable("stop the quarantines when the state of a breaker cannot be read or written",
		func(ctx context.Context, breakerFails func(context.Context, *v1alpha1.QuarantinePolicy) *quarantineStage) {
			policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(1))},
				errorRule())
			createPolicies(ctx, policy)
			names := failingNodes(ctx, "fail-closed", 2)
			s := breakerFails(ctx, policy)
			if s == nil {
				s = startStage(ctx)
				s.settle(ctx, names[0])
				Expect(getNode(ctx, names[0]).Spec.Unschedulable).To(BeTrue())
				denyUpdates(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
					Namespace: breakerNamespace, Name: ConfigMapName(policy.Name, breakerName)}}, "")
			}

			// The format: step 1 adds the finalizer in a pass of its own, before the pass that checks the breakers.
			s.mustPass(ctx, names[1])
			_, err := s.pass(ctx, names[1])

			Expect(err).To(MatchError(ContainSubstring("circuit breaker")))
			expectNotQuarantined(ctx, names[1])
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestBreakerStops_IsTrippedError_StopsSteps2And3/a trip whose write of the ConfigMap failed
		Entry("a trip whose write of the ConfigMap fails",
			func(context.Context, *v1alpha1.QuarantinePolicy) *quarantineStage { return nil }),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestBreakerStops_IsTrippedError_StopsSteps2And3/a failed count of the nodes
		Entry("a count of the nodes that fails", func(ctx context.Context, _ *v1alpha1.QuarantinePolicy) *quarantineStage {
			// The breaker counts the nodes of informers that do not run, so each count fails.
			stopped, err := cache.New(env.Config, managerCacheOptions())
			Expect(err).NotTo(HaveOccurred())

			policies, err := LoadPolicies(ctx, env.Client, stopped, env.Clientset, breakerNamespace)
			Expect(err).NotTo(HaveOccurred())

			store := datastore.NewKubernetesStore(informers, env.Client)

			return &quarantineStage{
				Reconciler: NewReconciler(store, informers, env.Clientset.CoreV1().Nodes(), policies),
				store:      store,
			}
		}),
	)
})
