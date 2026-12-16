package evaluator

import (
	"context"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
)

// stopBrokenExpression fails on a node that has no pool label: the rule does not test for the key.
const stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`

// directInformers returns the informers of the drains that read the pods from the API server: with no cache, each
// read sees the last write.
func directInformers() *informers.Informers {
	return informers.NewInformers(env.Client, env.Clientset, nil)
}

var _ = Describe("The decision of a drain", func() {
	DescribeTable("comes from the rule set with the highest priority that matches the node",
		func(ctx SpecContext, labels map[string]string, wantRuleSet string, wantStopped bool) {
			policy := createPolicy(ctx,
				v1alpha1.DrainRule{Name: "stop", Priority: 10, Match: nodeMatch(stopPoolExpression)},
				v1alpha1.DrainRule{Name: "drain", Match: nodeMatch("true"), PodPolicies: []v1alpha1.PodPolicy{
					{Mode: v1alpha1.DrainModeEvict},
				}},
			)

			_, evaluator := loadEvaluator(ctx)

			decision, err := evaluator.EvaluateFault(ctx, labelledNode("node-a", labels))
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{
				RuleSet: v1alpha1.RuleSetName(policy.Name, wantRuleSet), Stopped: wantStopped,
			}))
		},
		// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule match gives a stop
		Entry("a stop rule set that matches gives a stop", map[string]string{"pool": "quarantine-only"}, "stop", true),
		// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/no match continues to the drain
		Entry("a stop rule set that does not match gives way to the drain", map[string]string{"other": "value"},
			"drain", false),
	)

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule error gives an error
	It("fails, and decides nothing, when a rule set cannot be evaluated", func(ctx SpecContext) {
		createPolicy(ctx, v1alpha1.DrainRule{Name: "broken", Match: nodeMatch(stopBrokenExpression)})

		_, evaluator := loadEvaluator(ctx)

		decision, err := evaluator.EvaluateFault(ctx, labelledNode("node-a", map[string]string{"other": "value"}))
		Expect(err).To(HaveOccurred())
		Expect(decision).To(BeNil())
	})
})

var _ = Describe("The next step of a recorded drain", func() {
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a built-in drain with no pod left succeeds
	It("is the end of the drain when no selected pod is left", func(ctx SpecContext) {
		policy := createPolicy(ctx, v1alpha1.DrainRule{Name: "drain", Match: nodeMatch("true"),
			PodPolicies: []v1alpha1.PodPolicy{{Mode: v1alpha1.DrainModeEvict}}})

		policies, err := LoadPolicies(ctx, env.Client)
		Expect(err).NotTo(HaveOccurred())

		evaluator := NewNodeDrainEvaluator(policies, directInformers())

		action, err := evaluator.EvaluateRecordedDrain(ctx, uniqueName("node"),
			v1alpha1.RuleSetName(policy.Name, "drain"), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(action.Action).To(Equal(ActionUpdateStatus))
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a recorded custom drain with custom drain off waits and counts
	// The recorded method that the configuration cannot run is a recorded rule set that the DrainPolicies no longer
	// have, as the comment of EvaluateRecordedDrain says. The metric of NVSentinel has no counterpart.
	It("waits when the DrainPolicies no longer have the recorded rule set", func(ctx SpecContext) {
		_, evaluator := loadEvaluator(ctx)

		action, err := evaluator.EvaluateRecordedDrain(ctx, uniqueName("node"), "gone/drain", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(action.Action).To(Equal(ActionWait))
		Expect(action.WaitDelay).To(Equal(time.Minute))
	})
})

var _ = Describe("The pod policies of a drain", func() {
	// mixedPolicies are the pod policies of the evaluator of NVSentinel's pod_policies_test.go: the modes
	// AllowCompletion, Immediate and DeleteAfterTimeout are WaitForCompletion, Evict and DeleteAfterTimeout.
	mixedPolicies := func() *PodPolicyMatcher {
		return compile(
			v1alpha1.PodPolicy{
				PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: "mode", Operator: metav1.LabelSelectorOpIn, Values: []string{"completion", "overlap"},
				}}},
				Mode: v1alpha1.DrainModeWaitForCompletion,
			},
			v1alpha1.PodPolicy{
				PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: "mode", Operator: metav1.LabelSelectorOpIn, Values: []string{"immediate", "overlap"},
				}}},
				Mode: v1alpha1.DrainModeEvict,
			},
			v1alpha1.PodPolicy{
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"mode": "timeout"}},
				Mode:        v1alpha1.DrainModeDeleteAfterTimeout,
				Timeout:     &metav1.Duration{Duration: 5 * time.Minute},
			},
		)
	}

	// policyPod returns a pod with the label of a mode, as the filter of an action reads it.
	policyPod := func(namespace, mode string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: mode, Namespace: namespace, Labels: map[string]string{"mode": mode},
		}}
	}

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce
	// The counts of the reads of the cache need informers that count them, which the drainer does not have: the
	// specs check the action, its timeout, its namespaces and the pods that its filter selects.
	DescribeTable("give the step of the first mode with a pod: Evict, then DeleteAfterTimeout, then WaitForCompletion",
		func(ctx SpecContext, modes []string, wantAction DrainAction, wantTimeout time.Duration,
			wantSelected []string) {
			nodeName := uniqueName("node")
			namespaces := []string{createNamespace(ctx), createNamespace(ctx)}
			slices.Sort(namespaces)

			for _, namespace := range namespaces {
				for _, mode := range modes {
					createPod(ctx, namespace, mode, nodeName, map[string]string{"mode": mode})
				}
			}

			evaluator := &NodeDrainEvaluator{informers: directInformers()}

			result, err := evaluator.evaluatePodPolicyActions(ctx, nodeName, mixedPolicies(), nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Action).To(Equal(wantAction))
			Expect(result.Timeout).To(Equal(wantTimeout))

			if wantAction == ActionUpdateStatus {
				return
			}

			Expect(result.Namespaces).To(Equal(namespaces))
			Expect(result.PodFilter).NotTo(BeNil())

			var selected []string

			for _, mode := range modes {
				if result.PodFilter(policyPod(namespaces[0], mode)) {
					selected = append(selected, mode)
				}
			}

			Expect(selected).To(Equal(wantSelected))
		},
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/immediate first
		// The mode Evict has no timeout here: NVSentinel waits evictionTimeoutInSeconds for an eviction.
		Entry("Evict first", []string{"completion", "timeout", "immediate", "unmatched"}, ActionEvictImmediate,
			time.Duration(0), []string{"immediate"}),
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/timeout before completion
		Entry("DeleteAfterTimeout before WaitForCompletion", []string{"completion", "timeout", "unmatched"},
			ActionEvictWithTimeout, 5*time.Minute, []string{"timeout"}),
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/completion
		Entry("WaitForCompletion", []string{"completion", "unmatched"}, ActionCheckCompletion, time.Duration(0),
			[]string{"completion"}),
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/first policy wins
		Entry("the first pod policy wins", []string{"overlap", "unmatched"}, ActionCheckCompletion, time.Duration(0),
			[]string{"overlap"}),
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/unmatched does not block completion
		Entry("a pod that no pod policy selects does not hold up the end", []string{"unmatched"},
			ActionUpdateStatus, time.Duration(0), nil),
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce/empty completes
		Entry("a node with no pod ends the drain", nil, ActionUpdateStatus, time.Duration(0), nil),
	)

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/new match after snapshot
	// BLOCKED: the spec changes the cache between the observation of the pods and the check of the whole scope in one
	// evaluation. The evaluator reads the concrete *informers.Informers, so only a hook in the informers, or an
	// interface for them, lets a spec change what the second read sees. That is a change of non-test code.
	PIt("waits, and does not end the drain, when a pod comes into the scope after the observation")

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/mode changes during immediate deletion
	// BLOCKED: as above, the mode of a pod must change while CheckIfObservedPodsAreEvictedInImmediateMode
	// force-deletes it, in the same evaluation, which needs a hook in the informers.
	PIt("waits, and does not end the drain, when the mode of a pod changes during its forced deletion")

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheReadFails_DoesNotReportSuccess
	// The read fails for real: the cache has no index of the pods by node, which SetupIndexes adds. The evaluator
	// reads the namespaces of the node first, so the read fails before the observation of the pods.
	It("fails, and does not end the drain, when a read of the cache fails", func(ctx SpecContext) {
		unindexed, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme})
		Expect(err).NotTo(HaveOccurred())

		cacheCtx, cancel := context.WithCancel(context.Background())
		DeferCleanup(cancel)

		go func() {
			defer GinkgoRecover()
			Expect(unindexed.Start(cacheCtx)).To(Succeed())
		}()

		Expect(unindexed.WaitForCacheSync(ctx)).To(BeTrue())

		evaluator := &NodeDrainEvaluator{informers: informers.NewInformers(unindexed, env.Clientset, nil)}

		result, err := evaluator.evaluatePodPolicyActions(ctx, uniqueName("node"), mixedPolicies(), nil)
		Expect(err).To(MatchError(ContainSubstring("spec.nodeName")))
		Expect(result).To(BeNil())
	})
})
