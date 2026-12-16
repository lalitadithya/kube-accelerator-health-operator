package evaluator

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// timeoutMode is the mode DeleteAfterTimeout with a timeout of 10 minutes.
var timeoutMode = podMode{mode: v1alpha1.DrainModeDeleteAfterTimeout, timeout: 10 * time.Minute}

// compile compiles pod policies that must compile.
func compile(policies ...v1alpha1.PodPolicy) *PodPolicyMatcher {
	matcher, err := CompilePodDrainPolicies(policies)
	Expect(err).NotTo(HaveOccurred())

	return matcher
}

// ownedBy returns one owner reference of the kind, which is the controller of the pod or not.
func ownedBy(kind string, controller bool) []metav1.OwnerReference {
	return []metav1.OwnerReference{{Kind: kind, Name: "owner", Controller: new(controller)}}
}

var _ = Describe("The pod policies", func() {
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode
	// The selectors of NVSentinel, such as app in (trainer,worker),checkpoint,!disposable, are label selectors of
	// Kubernetes here, and the modes AllowCompletion and Immediate are WaitForCompletion and Evict.
	Context("that overlap", func() {
		var matcher *PodPolicyMatcher

		BeforeEach(func() {
			matcher = compile(
				v1alpha1.PodPolicy{
					Namespaces: []string{"train-*"},
					PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"trainer", "worker"}},
						{Key: "checkpoint", Operator: metav1.LabelSelectorOpExists},
						{Key: "disposable", Operator: metav1.LabelSelectorOpDoesNotExist},
					}},
					Mode: v1alpha1.DrainModeWaitForCompletion,
				},
				v1alpha1.PodPolicy{
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "worker"}},
					Mode:        v1alpha1.DrainModeEvict,
				},
				v1alpha1.PodPolicy{
					PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "app", Operator: metav1.LabelSelectorOpNotIn, Values: []string{"worker"}},
						{Key: "deadline", Operator: metav1.LabelSelectorOpExists},
					}},
					Mode:    v1alpha1.DrainModeDeleteAfterTimeout,
					Timeout: &metav1.Duration{Duration: 10 * time.Minute},
				},
			)
		})

		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode
		It("keep the labels that their selectors read", func() {
			Expect(matcher.LabelKeys()).To(Equal([]string{"app", "checkpoint", "deadline", "disposable"}))
		})

		DescribeTable("give a pod the mode of the first pod policy that selects it",
			func(namespace string, labels map[string]string, wantMode podMode, wantMatched bool) {
				mode, matched := matcher.Match(&corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Labels: labels},
				})
				Expect(matched).To(Equal(wantMatched))
				Expect(mode).To(Equal(wantMode))
			},
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/first match wins over immediate
			Entry("the first match wins over Evict", "train-a", map[string]string{"app": "worker", "checkpoint": "yes"},
				podMode{mode: v1alpha1.DrainModeWaitForCompletion}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/namespace restriction
			Entry("the namespaces restrict a pod policy", "other",
				map[string]string{"app": "worker", "checkpoint": "yes"}, podMode{mode: v1alpha1.DrainModeEvict}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/nonexistence requirement
			Entry("a requirement that a label does not exist", "train-a",
				map[string]string{"app": "worker", "checkpoint": "yes", "disposable": ""},
				podMode{mode: v1alpha1.DrainModeEvict}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/set exclusion
			Entry("a set exclusion", "train-a", map[string]string{"app": "trainer", "deadline": "yes"}, timeoutMode,
				true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/Kubernetes notin matches absent key
			Entry("NotIn matches an absent key, as in Kubernetes", "train-a", map[string]string{"deadline": "yes"},
				timeoutMode, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/unmatched stays outside scope
			Entry("a pod that no pod policy selects stays outside the drain", "train-a",
				map[string]string{"app": "trainer"}, podMode{}, false),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode/unlabelled stays outside scope
			Entry("a pod with no label stays outside the drain", "train-a", nil, podMode{}, false),
		)
	})

	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind
	Context("with owner kinds", func() {
		var matcher *PodPolicyMatcher

		BeforeEach(func() {
			matcher = compile(
				v1alpha1.PodPolicy{
					PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "checkpoint", Operator: metav1.LabelSelectorOpExists},
					}},
					OwnerKinds: []string{"StatefulSet"},
					Mode:       v1alpha1.DrainModeWaitForCompletion,
				},
				v1alpha1.PodPolicy{
					Namespaces: []string{"train-*"},
					OwnerKinds: []string{"StatefulSet", "Job"},
					Mode:       v1alpha1.DrainModeDeleteAfterTimeout,
					Timeout:    &metav1.Duration{Duration: 10 * time.Minute},
				},
				v1alpha1.PodPolicy{OwnerKinds: []string{"ReplicaSet"}, Mode: v1alpha1.DrainModeEvict},
			)
		})

		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind
		It("keep only the labels that their selectors read", func() {
			Expect(matcher.LabelKeys()).To(Equal([]string{"checkpoint"}))
		})

		checkpoint := map[string]string{"checkpoint": "yes"}

		DescribeTable("select a pod by the kind of its controller",
			func(namespace string, labels map[string]string, owners []metav1.OwnerReference, wantMode podMode,
				wantMatched bool) {
				mode, matched := matcher.Match(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Namespace: namespace, Labels: labels, OwnerReferences: owners,
				}})
				Expect(matched).To(Equal(wantMatched))
				Expect(mode).To(Equal(wantMode))
			},
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/selector and owner kind match
			Entry("a selector and an owner kind match", "other", checkpoint, ownedBy("StatefulSet", true),
				podMode{mode: v1alpha1.DrainModeWaitForCompletion}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/owner kind alone matches
			Entry("an owner kind alone matches", "train-a", nil, ownedBy("StatefulSet", true), timeoutMode, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/any listed kind matches
			Entry("any listed kind matches", "train-a", nil, ownedBy("Job", true), timeoutMode, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/namespace restriction
			Entry("the namespaces restrict a pod policy", "other", nil, ownedBy("Job", true), podMode{}, false),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/selector does not widen owner kinds
			Entry("a selector does not widen the owner kinds", "train-a", checkpoint, ownedBy("ReplicaSet", true),
				podMode{mode: v1alpha1.DrainModeEvict}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/kind is case sensitive
			Entry("a kind is case sensitive", "train-a", nil, ownedBy("statefulset", true), podMode{}, false),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/non-controller owner is ignored
			Entry("an owner that is not the controller is ignored", "train-a", checkpoint,
				ownedBy("StatefulSet", false), podMode{}, false),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/controller among several owners
			Entry("the controller among several owners", "train-a", nil,
				append(ownedBy("StatefulSet", false), ownedBy("ReplicaSet", true)...),
				podMode{mode: v1alpha1.DrainModeEvict}, true),
			// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind/bare pod stays outside scope
			Entry("a pod with no controller stays outside the drain", "train-a", checkpoint, nil, podMode{}, false),
		)
	})

	DescribeTable("that cannot apply fail to compile, and name the pod policy",
		func(policy v1alpha1.PodPolicy, want string) {
			_, err := CompilePodDrainPolicies([]v1alpha1.PodPolicy{policy})
			Expect(err).To(MatchError(ContainSubstring("podPolicies[0]")))
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/invalid selector
		Entry("an invalid selector", v1alpha1.PodPolicy{
			PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
				{Key: "app", Operator: metav1.LabelSelectorOpIn},
			}},
			Mode: v1alpha1.DrainModeEvict,
		}, "invalid podSelector"),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/invalid mode
		Entry("an invalid mode", v1alpha1.PodPolicy{Mode: "DeleteEverything"}, `unsupported mode "DeleteEverything"`),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/empty owner kind
		Entry("an empty owner kind", v1alpha1.PodPolicy{OwnerKinds: []string{""}, Mode: v1alpha1.DrainModeEvict},
			`ownerKinds[0]: invalid kind ""`),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/padded owner kind
		Entry("a padded owner kind", v1alpha1.PodPolicy{OwnerKinds: []string{" Job"}, Mode: v1alpha1.DrainModeEvict},
			`ownerKinds[0]: invalid kind " Job"`),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/invalid namespace
		Entry("an invalid namespace glob", v1alpha1.PodPolicy{Namespaces: []string{"["}, Mode: v1alpha1.DrainModeEvict},
			"invalid namespace pattern"),
	)

	// The drainer differs on purpose: the API documents that a pod policy with no selector selects every pod, where
	// NVSentinel rejects a pod drain policy with no selector.
	DescribeTable("with no selector select every pod",
		func(selector *metav1.LabelSelector) {
			matcher := compile(v1alpha1.PodPolicy{PodSelector: selector, Mode: v1alpha1.DrainModeEvict})
			Expect(matcher.LabelKeys()).To(BeEmpty())

			mode, matched := matcher.Match(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: "workload", Labels: map[string]string{"app": "worker"},
			}})
			Expect(matched).To(BeTrue())
			Expect(mode).To(Equal(podMode{mode: v1alpha1.DrainModeEvict}))
		},
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/missing selector
		Entry("no selector", nil),
		// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestLoadTomlConfigFromString_InvalidPodPolicies_ReturnsValidationError/empty selector
		Entry("an empty selector", &metav1.LabelSelector{}),
	)

	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherLabelKeys_NamespaceOnlyConfig_ReturnsNoKeys
	It("keep no label when they select by namespace only, and select no pod when there is none", func() {
		Expect(compile(v1alpha1.PodPolicy{Namespaces: []string{"*"}, Mode: v1alpha1.DrainModeWaitForCompletion}).
			LabelKeys()).To(BeEmpty())

		_, matched := compile().Match(&corev1.Pod{})
		Expect(matched).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics
	// The drainer has no system namespaces: a pod policy with the mode Skip, before a pod policy that selects every
	// pod, keeps the pods of the namespaces that NVSentinel excludes with ^(kube-.*|nvsentinel)$. Its globs match the
	// whole name of the namespace, as the anchored regular expression does.
	DescribeTable("leave the pods of a pod policy with the mode Skip outside the drain",
		func(namespace string, skipped bool) {
			matcher := compile(
				v1alpha1.PodPolicy{Namespaces: []string{"kube-*", "nvsentinel"}, Mode: v1alpha1.DrainModeSkip},
				v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict},
			)

			mode, matched := matcher.Match(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace}})
			Expect(matched).To(Equal(!skipped))

			if !skipped {
				Expect(mode).To(Equal(podMode{mode: v1alpha1.DrainModeEvict}))
			}
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/kube-system
		Entry("kube-system", "kube-system", true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/kube-public
		Entry("kube-public", "kube-public", true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/nvsentinel
		Entry("nvsentinel", "nvsentinel", true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/user-kube-system
		Entry("user-kube-system", "user-kube-system", false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestExcludedPodTransformUsesRuntimeNamespaceRegexSemantics/workload
		Entry("workload", "workload", false),
	)
})
