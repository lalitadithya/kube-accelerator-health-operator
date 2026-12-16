package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// The specs of the circuit breakers of the QuarantinePolicies in the passes of the stage (the circuit breaker specs
// of the reconciler of fault-quarantine). A breaker counts every node of the cluster, where the breaker of NVSentinel
// counts the nodes with its GPU node label, so each spec counts the nodes that it creates. A breaker trips at the
// first check after its limit is reached, and an operator resets it: the status CLOSED in its ConfigMap, and a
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
	cb.Name = breakerName
	policy := quarantinePolicy(uniqueName("breaker"), rules...)
	policy.Spec.CircuitBreakers = []v1alpha1.CircuitBreaker{cb}
	DeferCleanup(deleteObject, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: ConfigMapName(policy.Name, breakerName), Namespace: breakerNamespace}})

	return policy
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
		// fault-quarantine forces the tripped breaker CLOSED and checks that it does not trip again after the
		// window. A breaker of the stage stays TRIPPED until a reset: the spec checks that the quarantines that leave
		// the window no longer count.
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
	// BUG: a breaker counts the quarantine of a deleted node for as long as it is in the window. fault-quarantine
	// forgets the cordons of the deleted nodes when the last GPU node is deleted (ForgetDeletedNodes, called from the
	// last-GPU-node-deleted callback of its node informer), so that the nodes that come back start with a full
	// budget. The breaker package has no ForgetDeletedNodes, and the controller does not call it when the last Node is
	// deleted: the replacement of the only node, after a quarantine, trips the breaker at its first quarantine.
	// Needed: ForgetDeletedNodes in pkg/quarantine/breaker, called by the quarantine controller when the last Node is
	// deleted.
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
	It("stop the quarantines and the releases while tripped, but not the cancels, until a reset", func(ctx context.Context) {
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(2))},
			errorRule())
		s := newStage(ctx, policy)
		names := failingNodes(ctx, "tripped", 3)
		cancelled, released, waiting := names[0], names[1], names[2]
		s.settle(ctx, cancelled)
		s.settle(ctx, released)
		s.settle(ctx, waiting)
		expectNotQuarantined(ctx, waiting)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))

		updateNode(ctx, cancelled, uncordon)
		s.settle(ctx, cancelled)
		expectCancelled(ctx, cancelled, uncordonedMessage)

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
				Reconciler: NewReconciler(store, informers, env.Client, env.Clientset.CoreV1().Nodes(), policies),
				store:      store,
			}
		}),
	)
})
