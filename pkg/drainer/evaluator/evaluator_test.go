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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// stopBrokenExpression fails on a node that has no pool label: the rule does not test for the key.
const stopBrokenExpression = `node.metadata.labels["pool"] == "quarantine-only"`

var _ = Describe("The drain section of a plan", func() {
	DescribeTable("comes from the rule with the highest priority that matches and that has a drain section",
		func(ctx SpecContext, labels map[string]string, wantStopped bool) {
			createPolicy(ctx,
				withPriority(stopRule("stop", nodeMatch(stopPoolExpression)), 10),
				drainRule("drain", nodeMatch("true"), evict),
			)

			_, evaluator := loadEvaluator(ctx)

			section, err := evaluator.PlanSection(ctx, failures(v1alpha1.IncidentTypeNodeFailed)[0],
				labelledNode("node-a", labels))
			Expect(err).NotTo(HaveOccurred())

			if wantStopped {
				Expect(section).To(BeNil())

				return
			}

			Expect(section).To(HaveField("Policies", ConsistOf(evict)))
		},
		// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule match gives a stop
		Entry("a stop rule set that matches gives a stop", map[string]string{"pool": "quarantine-only"}, true),
		// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/no match continues to the drain
		Entry("a stop rule set that does not match gives way to the drain", map[string]string{"other": "value"},
			false),
	)

	DescribeTable("comes from a rule that reads the failure of the plan",
		func(ctx SpecContext, failureType v1alpha1.IncidentType, wantStopped bool) {
			createPolicy(ctx,
				withPriority(drainRule("gpus", incidentMatch("incident.type == 'DeviceFailed'"), evict), 10),
				stopRule("other", nodeMatch("true")),
			)

			_, evaluator := loadEvaluator(ctx)

			section, err := evaluator.PlanSection(ctx, failures(failureType)[0], labelledNode("node-a", nil))
			Expect(err).NotTo(HaveOccurred())

			if wantStopped {
				Expect(section).To(BeNil())

				return
			}

			Expect(section).To(HaveField("Policies", ConsistOf(evict)))
		},
		Entry("the failure of a GPU", v1alpha1.IncidentTypeDeviceFailed, false),
		Entry("the failure of the node, which the next rule matches", v1alpha1.IncidentTypeNodeFailed, true),
	)

	It("comes from the next rule when the rule with the highest priority has no drain section", func(ctx SpecContext) {
		policy := createPolicy(ctx,
			v1alpha1.PipelineRule{Name: "quarantine-only", Priority: 100, Match: nodeMatch("true"),
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}},
			drainRule("drain", nodeMatch("true"), evict),
		)

		policies, evaluator := loadEvaluator(ctx)
		Expect(pipelinepolicy.Rules(policies, pipelinepolicy.Drain)).To(ConsistOf(
			HaveField("Name", v1alpha1.RuleSetName(policy.Name, "drain"))))

		section, err := evaluator.PlanSection(ctx, failures(v1alpha1.IncidentTypeNodeFailed)[0],
			labelledNode("node-a", nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(section).To(HaveField("Policies", ConsistOf(evict)))
	})

	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateFault_Faults_DecideWithoutWriting/a stop rule error gives an error
	It("fails, and gives no section, when a rule set cannot be evaluated", func(ctx SpecContext) {
		createPolicy(ctx, stopRule("broken", nodeMatch(stopBrokenExpression)))

		_, evaluator := loadEvaluator(ctx)

		section, err := evaluator.PlanSection(ctx, failures(v1alpha1.IncidentTypeNodeFailed)[0],
			labelledNode("node-a", map[string]string{"other": "value"}))
		Expect(err).To(HaveOccurred())
		Expect(section).To(BeNil())
	})
})

var _ = Describe("The next step of a planned drain", func() {
	// NVSentinel: node-drainer/pkg/evaluator/nodestore_test.go: TestEvaluateRecordedDrain_RecordedMethods_GiveTheNextStepOfTheRecord/a built-in drain with no pod left succeeds
	It("is the end of the drain when no selected pod is left", func(ctx SpecContext) {
		createPolicy(ctx, drainRule("drain", nodeMatch("true"), evict))

		evaluator := NewNodeDrainEvaluator(loadPolicies(ctx), env.Client, env.Clientset, nil)

		podPolicies, err := CompilePodDrainPolicies([]v1alpha1.PodPolicy{evict})
		Expect(err).NotTo(HaveOccurred())

		action, err := evaluator.EvaluateRecordedDrain(ctx, uniqueName("node"), podPolicies, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(action.Action).To(Equal(ActionUpdateStatus))
	})
})

var _ = Describe("The pod policies of a drain", func() {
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

	policyPod := func(namespace, mode string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: mode, Namespace: namespace, Labels: map[string]string{"mode": mode},
		}}
	}

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_MixedModes_ListsEachNamespaceOnce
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

			evaluator := &NodeDrainEvaluator{reader: env.Client, clientset: env.Clientset}

			result, err := evaluator.EvaluateRecordedDrain(ctx, nodeName, mixedPolicies(), nil)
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
		Entry("a node with no pod ends the drain", nil, ActionUpdateStatus, time.Duration(0), nil),
	)

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheChangesBeforeCompletion_WaitsThenDrains/mode changes during immediate deletion
	PIt("waits, and does not end the drain, when the mode of a pod changes during its forced deletion")

	// NVSentinel: node-drainer/pkg/evaluator/pod_policies_test.go: TestEvaluatePodPolicyActions_CacheReadFails_DoesNotReportSuccess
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

		evaluator := &NodeDrainEvaluator{reader: unindexed, clientset: env.Clientset}

		result, err := evaluator.EvaluateRecordedDrain(ctx, uniqueName("node"), mixedPolicies(), nil)
		Expect(err).To(MatchError(ContainSubstring("spec.nodeName")))
		Expect(result).To(BeNil())
	})
})
