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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
)

// stopBrokenExpression fails on a node that has no pool label: the rule does not test for the key.
const stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`

// directInformers returns informers that read the pods from the API server: with no cache, each read sees the last
// write.
func directInformers() *informers.Informers {
	return informers.NewInformers(env.Client, env.Clientset, nil)
}

var _ = Describe("The decision of a drain", func() {
	DescribeTable("comes from the rule with the highest priority that matches and that has a drain section",
		func(ctx SpecContext, labels map[string]string, wantRuleSet string, wantStopped bool) {
			policy := createPolicy(ctx,
				withPriority(stopRule("stop", nodeMatch(stopPoolExpression)), 10),
				drainRule("drain", nodeMatch("true"), evict),
			)

			_, evaluator := loadEvaluator(ctx)

			decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed),
				labelledNode("node-a", labels))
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

	// A rule can read the open failures of the Incident: node-drainer reads only the Node. A rule matches when it
	// matches one of the open failures, so a node with no open failure matches no rule.
	DescribeTable("comes from a rule that reads the open failures of the Incident",
		func(ctx SpecContext, types []v1alpha1.IncidentType, wantRule string, wantStopped bool) {
			policy := createPolicy(ctx,
				withPriority(drainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"), evict), 10),
				stopRule("other", nodeMatch("true")),
			)

			_, evaluator := loadEvaluator(ctx)

			want := &Decision{Stopped: wantStopped}
			if wantRule != "" {
				want.RuleSet = v1alpha1.RuleSetName(policy.Name, wantRule)
			}

			decision, err := evaluator.EvaluateFault(ctx, failures(types...), labelledNode("node-a", nil))
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(want))
		},
		Entry("the failure of a GPU", []v1alpha1.IncidentType{v1alpha1.IncidentTypeDeviceFailed}, "gpus", false),
		Entry("the failure of the node, which the next rule matches",
			[]v1alpha1.IncidentType{v1alpha1.IncidentTypeNodeFailed}, "other", true),
		Entry("the failures of the node and of a GPU, one of which the first rule matches",
			[]v1alpha1.IncidentType{v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeDeviceFailed}, "gpus", false),
		Entry("no open failure, which no rule matches", []v1alpha1.IncidentType(nil), "", true),
	)

	// A rule with no drain section decides nothing for the drain. It is a disabled rule set of NVSentinel for this
	// stage only: the rule can decide the other stages.
	It("comes from the next rule when the rule with the highest priority has no drain section", func(ctx SpecContext) {
		policy := createPolicy(ctx,
			v1alpha1.PipelineRule{Name: "quarantine-only", Priority: 100, Match: nodeMatch("true"),
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}},
			drainRule("drain", nodeMatch("true"), evict),
		)

		sections, evaluator := loadEvaluator(ctx)
		Expect(sections.podPolicies).To(HaveKey(v1alpha1.RuleSetName(policy.Name, "drain")))
		Expect(sections.podPolicies).NotTo(HaveKey(v1alpha1.RuleSetName(policy.Name, "quarantine-only")))

		decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed),
			labelledNode("node-a", nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(decision).To(Equal(&Decision{RuleSet: v1alpha1.RuleSetName(policy.Name, "drain")}))
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule error gives an error
	It("fails, and decides nothing, when a rule set cannot be evaluated", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("broken", nodeMatch(stopBrokenExpression)))

		_, evaluator := loadEvaluator(ctx)

		decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed),
			labelledNode("node-a", map[string]string{"other": "value"}))
		Expect(err).To(HaveOccurred())
		Expect(decision).To(BeNil())
	})
})

var _ = Describe("The next step of a recorded drain", func() {
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a built-in drain with no pod left succeeds
	It("is the end of the drain when no selected pod is left", func(ctx SpecContext) {
		policy := createPolicy(ctx, drainRule("drain", nodeMatch("true"), evict))

		policies, sections := loadPolicies(ctx)
		evaluator := NewNodeDrainEvaluator(policies, sections, directInformers())

		podPolicies, err := evaluator.RecordedPodPolicies(v1alpha1.RuleSetName(policy.Name, "drain"))
		Expect(err).NotTo(HaveOccurred())

		action, err := evaluator.EvaluateRecordedDrain(ctx, uniqueName("node"), podPolicies, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(action.Action).To(Equal(ActionUpdateStatus))
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a recorded custom drain with custom drain off waits and counts
	// A recorded rule that the PipelinePolicies no longer have with a drain section replaces the recorded method that
	// the configuration cannot run. The drainer differs on purpose: the evaluation fails, where NVSentinel waits with
	// no error. The error shows the cause until a start of the controller reads the rule again.
	It("fails when the PipelinePolicies no longer have the recorded rule set", func(ctx SpecContext) {
		_, evaluator := loadEvaluator(ctx)

		podPolicies, err := evaluator.RecordedPodPolicies("gone/drain")
		Expect(err).To(MatchError(ErrRuleGone))
		Expect(err).To(MatchError(ContainSubstring("gone/drain")))
		Expect(podPolicies).To(BeNil())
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
	// The specs do not count the cache reads. They check the action, its timeout, its namespaces and the pods that its
	// filter selects.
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
		// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/new match after snapshot
		// The drainer differs on purpose: the drain ends on the one read of the pass, with no second read of the
		// scope. A pod that comes later is for a later pass.
		Entry("a node with no pod ends the drain", nil, ActionUpdateStatus, time.Duration(0), nil),
	)

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/mode changes during immediate deletion
	// BLOCKED: the mode of a pod must change while CheckIfObservedPodsAreEvictedInImmediateMode force-deletes it. The
	// spec needs a hook in the informers.
	PIt("waits, and does not end the drain, when the mode of a pod changes during its forced deletion")

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheReadFails_DoesNotReportSuccess
	// The read fails for real: the cache has no index of the pods by node. The evaluator reads the namespaces of the
	// node first, so that read fails.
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
