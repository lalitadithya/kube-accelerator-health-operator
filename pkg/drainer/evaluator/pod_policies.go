package evaluator

// NVSentinel: node-drainer/pkg/config/pod_policies.go

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// podMode is the mode of the pods of a pod policy, with the timeout of DeleteAfterTimeout.
type podMode struct {
	// mode is the drain mode.
	mode v1alpha1.DrainMode
	// timeout is the timeout of DeleteAfterTimeout.
	timeout time.Duration
}

// compiledPodDrainPolicy is a pod policy with its parsed selector.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compiledPodDrainPolicy
type compiledPodDrainPolicy struct {
	// namespaces are the namespace globs of the policy.
	namespaces []string
	// selector is the parsed pod selector of the policy.
	selector labels.Selector
	// ownerKinds are the controller kinds of the policy, or nil for any controller.
	ownerKinds map[string]bool
	// mode is the mode of the pods of the policy.
	mode podMode
}

// PodPolicyMatcher matches pods to the pod policies of a rule, and does not change after its compile.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher
type PodPolicyMatcher struct {
	// policies are the compiled pod policies, in their order.
	policies []compiledPodDrainPolicy
	// labelKeys are the pod labels that the selectors read.
	labelKeys []string
}

// CompilePodDrainPolicies validates the pod policies and parses their selectors once, at startup.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: CompilePodDrainPolicies
func CompilePodDrainPolicies(policies []v1alpha1.PodPolicy) (*PodPolicyMatcher, error) {
	matcher := &PodPolicyMatcher{}
	keys := make(map[string]bool)

	for index, policy := range policies {
		compiled, err := compilePodDrainPolicy(policy)
		if err != nil {
			return nil, fmt.Errorf("podPolicies[%d]: %w", index, err)
		}

		selector := compiled.selector

		requirements, _ := selector.Requirements()
		for _, requirement := range requirements {
			keys[requirement.Key()] = true
		}

		matcher.policies = append(matcher.policies, compiled)
	}

	for key := range keys {
		matcher.labelKeys = append(matcher.labelKeys, key)
	}

	sort.Strings(matcher.labelKeys)

	return matcher, nil
}

// compilePodDrainPolicy validates the pod policy, and parses its selector: no selector selects every pod.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compilePodDrainPolicy
func compilePodDrainPolicy(policy v1alpha1.PodPolicy) (compiledPodDrainPolicy, error) {
	mode, err := compileMode(policy)
	if err != nil {
		return compiledPodDrainPolicy{}, err
	}

	namespaces, err := compileNamespaces(policy.Namespaces)
	if err != nil {
		return compiledPodDrainPolicy{}, err
	}

	ownerKinds, err := compileOwnerKinds(policy.OwnerKinds)
	if err != nil {
		return compiledPodDrainPolicy{}, err
	}

	if policy.PodSelector == nil {
		return compiledPodDrainPolicy{
			namespaces: namespaces, selector: labels.Everything(), ownerKinds: ownerKinds, mode: mode,
		}, nil
	}

	selector, err := metav1.LabelSelectorAsSelector(policy.PodSelector)
	if err != nil {
		return compiledPodDrainPolicy{}, fmt.Errorf("invalid podSelector: %w", err)
	}

	return compiledPodDrainPolicy{
		namespaces: namespaces, selector: selector, ownerKinds: ownerKinds, mode: mode,
	}, nil
}

// compileMode validates the mode of the pod policy, and returns the mode with its timeout.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compilePodDrainPolicy
func compileMode(policy v1alpha1.PodPolicy) (podMode, error) {
	switch policy.Mode {
	case v1alpha1.DrainModeEvict, v1alpha1.DrainModeWaitForCompletion, v1alpha1.DrainModeDeleteAfterTimeout,
		v1alpha1.DrainModeSkip:
	case v1alpha1.DrainModeEvictionRequest, v1alpha1.DrainModeExternal:
		return podMode{}, fmt.Errorf("mode %q is not supported yet", policy.Mode)
	default:
		return podMode{}, fmt.Errorf("unsupported mode %q", policy.Mode)
	}

	mode := podMode{mode: policy.Mode}
	if policy.Timeout != nil {
		mode.timeout = policy.Timeout.Duration
	}

	return mode, nil
}

// compileNamespaces validates the namespace globs of a pod policy. An empty list matches all namespaces.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compilePodDrainPolicy
func compileNamespaces(namespaces []string) ([]string, error) {
	if len(namespaces) == 0 {
		namespaces = []string{"*"}
	}

	for _, namespace := range namespaces {
		if _, err := filepath.Match(namespace, ""); err != nil {
			return nil, fmt.Errorf("invalid namespace pattern: %w", err)
		}
	}

	return namespaces, nil
}

// compileOwnerKinds returns the set of owner kinds, or nil when the policy does not select by owner.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compileOwnerKinds
func compileOwnerKinds(kinds []string) (map[string]bool, error) {
	if len(kinds) == 0 {
		return nil, nil
	}

	ownerKinds := make(map[string]bool, len(kinds))

	for index, kind := range kinds {
		if kind == "" || strings.TrimSpace(kind) != kind {
			return nil, fmt.Errorf("ownerKinds[%d]: invalid kind %q", index, kind)
		}

		ownerKinds[kind] = true
	}

	return ownerKinds, nil
}

// LabelKeys returns the pod labels that the selectors read. The pod cache keeps only these labels.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher.LabelKeys
func (m *PodPolicyMatcher) LabelKeys() []string {
	return append([]string(nil), m.labelKeys...)
}

// Match returns the mode of the first pod policy that selects the pod, and false for no policy or the mode Skip.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher.Match
func (m *PodPolicyMatcher) Match(pod *v1.Pod) (podMode, bool) {
	for _, policy := range m.policies {
		if policy.matchesNamespace(pod) && policy.selector.Matches(labels.Set(pod.Labels)) && policy.matchesOwner(pod) {
			return policy.mode, policy.mode.mode != v1alpha1.DrainModeSkip
		}
	}

	return podMode{}, false
}

// matchesNamespace reports whether one of the namespace globs of the policy matches the namespace of the pod.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher.Match
func (p compiledPodDrainPolicy) matchesNamespace(pod *v1.Pod) bool {
	for _, namespace := range p.namespaces {
		if matches, _ := filepath.Match(namespace, pod.Namespace); matches {
			return true
		}
	}

	return false
}

// matchesOwner reports whether the kind of the controller of the pod is one of the owner kinds of the policy.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compiledPodDrainPolicy.matchesOwner
func (p compiledPodDrainPolicy) matchesOwner(pod *v1.Pod) bool {
	if p.ownerKinds == nil {
		return true
	}

	controller := metav1.GetControllerOfNoCopy(pod)

	return controller != nil && p.ownerKinds[controller.Kind]
}
