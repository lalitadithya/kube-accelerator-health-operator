package evaluator

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// podMode is the mode of the pods of a pod policy, with the timeout of DeleteAfterTimeout.
type podMode struct {
	mode    v1alpha1.DrainMode
	timeout time.Duration
}

type compiledPodDrainPolicy struct {
	namespaces []string
	selector   labels.Selector
	ownerKinds map[string]bool
	mode       podMode
}

// PodPolicyMatcher is immutable after construction and can be shared by drain workers.
type PodPolicyMatcher struct {
	policies  []compiledPodDrainPolicy
	labelKeys []string
}

// CompilePodDrainPolicies validates the policies and parses selectors once at startup.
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

// compilePodDrainPolicy validates the mode and the namespace globs, parses the pod selector and collects the owner
// kinds. No namespace matches all namespaces, and a policy with no selector selects every pod: the drain stage has
// no system namespaces, so a policy with the mode Skip keeps them.
func compilePodDrainPolicy(policy v1alpha1.PodPolicy) (compiledPodDrainPolicy, error) {
	switch policy.Mode {
	case v1alpha1.DrainModeEvict, v1alpha1.DrainModeWaitForCompletion, v1alpha1.DrainModeDeleteAfterTimeout,
		v1alpha1.DrainModeSkip:
	case v1alpha1.DrainModeEvictionRequest, v1alpha1.DrainModeExternal:
		return compiledPodDrainPolicy{}, fmt.Errorf("mode %q is not supported yet", policy.Mode)
	default:
		return compiledPodDrainPolicy{}, fmt.Errorf("unsupported mode %q", policy.Mode)
	}

	mode := podMode{mode: policy.Mode}
	if policy.Timeout != nil {
		mode.timeout = policy.Timeout.Duration
	}

	namespaces := policy.Namespaces
	if len(namespaces) == 0 {
		namespaces = []string{"*"}
	}

	for _, namespace := range namespaces {
		if _, err := filepath.Match(namespace, ""); err != nil {
			return compiledPodDrainPolicy{}, fmt.Errorf("invalid namespace pattern: %w", err)
		}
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

// compileOwnerKinds returns the set of owner kinds, or nil when the policy does not match on owners.
// Kinds are compared exactly, as Kubernetes stores them in owner references (e.g. "StatefulSet").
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

// LabelKeys lists the only pod labels the informer needs to retain.
func (m *PodPolicyMatcher) LabelKeys() []string {
	return append([]string(nil), m.labelKeys...)
}

// Match returns the mode of the first matching policy, or false for pods outside the drain scope: the pods that no
// policy matches, and the pods of a policy with the mode Skip.
func (m *PodPolicyMatcher) Match(pod *v1.Pod) (podMode, bool) {
	for _, policy := range m.policies {
		if policy.matchesNamespace(pod) && policy.selector.Matches(labels.Set(pod.Labels)) && policy.matchesOwner(pod) {
			return policy.mode, policy.mode.mode != v1alpha1.DrainModeSkip
		}
	}

	return podMode{}, false
}

// matchesNamespace reports whether one of the namespace globs of the policy matches the namespace of the pod.
func (p compiledPodDrainPolicy) matchesNamespace(pod *v1.Pod) bool {
	for _, namespace := range p.namespaces {
		if matches, _ := filepath.Match(namespace, pod.Namespace); matches {
			return true
		}
	}

	return false
}

// matchesOwner reports whether the pod's controller has one of the policy's owner kinds.
// Pods without a controller, such as bare pods, never match a policy that sets ownerKinds.
func (p compiledPodDrainPolicy) matchesOwner(pod *v1.Pod) bool {
	if p.ownerKinds == nil {
		return true
	}

	controller := metav1.GetControllerOfNoCopy(pod)

	return controller != nil && p.ownerKinds[controller.Kind]
}
