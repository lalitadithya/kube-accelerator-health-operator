package evaluator

// NVSentinel: node-drainer/pkg/config/pod_policies.go

import (
	"fmt"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// PodPolicyMatcher matches pods to the pod policies of a rule, and does not change after its compile.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher
type PodPolicyMatcher struct {
	// policies are the compiled pod policies, in their order.
	policies []compiledPodDrainPolicy
}

// CompilePodDrainPolicies checks the pod policies with kinds and parses their selectors, at startup and in a reconcile.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: CompilePodDrainPolicies
func CompilePodDrainPolicies(
	policies []incidentv1alpha1.PodPolicy,
	kinds incidentv1alpha1.DeviceKinds,
) (*PodPolicyMatcher, error) {
	matcher := &PodPolicyMatcher{}

	for index, policy := range policies {
		compiled, err := compilePodDrainPolicy(policy, kinds)
		if err != nil {
			return nil, fmt.Errorf("failed to compile podPolicies[%d]: %w", index, err)
		}

		matcher.policies = append(matcher.policies, compiled)
	}

	return matcher, nil
}

// compilePodDrainPolicy validates the pod policy, also onlyPodRequestingDevices with kinds, and parses its selector.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compilePodDrainPolicy
func compilePodDrainPolicy(
	policy incidentv1alpha1.PodPolicy,
	kinds incidentv1alpha1.DeviceKinds,
) (compiledPodDrainPolicy, error) {
	if policy.OnlyPodRequestingDevices && len(kinds) == 0 {
		return compiledPodDrainPolicy{}, fmt.Errorf(
			"onlyPodRequestingDevices needs at least one device kind, and --device-config has none: %w",
			sharederrors.ErrInvalid,
		)
	}

	mode, err := compileMode(policy)
	if err != nil {
		return compiledPodDrainPolicy{}, fmt.Errorf("failed to compile the mode: %w", err)
	}

	namespaces, err := compileNamespaces(policy.Namespaces)
	if err != nil {
		return compiledPodDrainPolicy{}, fmt.Errorf("failed to compile the namespaces: %w", err)
	}

	ownerKinds, err := compileOwnerKinds(policy.OwnerKinds)
	if err != nil {
		return compiledPodDrainPolicy{}, fmt.Errorf("failed to compile the owner kinds: %w", err)
	}

	compiled := compiledPodDrainPolicy{
		namespaces:     namespaces,
		selector:       labels.Everything(),
		ownerKinds:     ownerKinds,
		mode:           mode,
		onlyDevicePods: policy.OnlyPodRequestingDevices,
	}

	if policy.PodSelector == nil {
		return compiled, nil
	}

	if compiled.selector, err = metav1.LabelSelectorAsSelector(policy.PodSelector); err != nil {
		return compiledPodDrainPolicy{}, fmt.Errorf("failed to parse the podSelector: %w", err)
	}

	return compiled, nil
}

// compileMode refuses a mode that the drainer does not support yet, and returns the mode with its timeout.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compilePodDrainPolicy
func compileMode(policy incidentv1alpha1.PodPolicy) (podMode, error) {
	switch policy.Mode {
	case incidentv1alpha1.DrainModeEvict,
		incidentv1alpha1.DrainModeWaitForCompletion,
		incidentv1alpha1.DrainModeDeleteAfterTimeout,
		incidentv1alpha1.DrainModeExternal,
		incidentv1alpha1.DrainModeSkip:
	case incidentv1alpha1.DrainModeEvictionRequest:
		return podMode{}, fmt.Errorf("mode %q is not supported yet", policy.Mode)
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
			return nil, fmt.Errorf("failed to parse the namespace glob %q: %w", namespace, err)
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
		if strings.TrimSpace(kind) != kind {
			return nil, fmt.Errorf("ownerKinds[%d]: invalid kind %q", index, kind)
		}

		ownerKinds[kind] = true
	}

	return ownerKinds, nil
}

// Match returns the first pod policy that selects the pod, and false for no policy or the mode Skip.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher.Match
func (m *PodPolicyMatcher) Match(pod *corev1.Pod) (compiledPodDrainPolicy, bool) {
	for _, policy := range m.policies {
		inNamespace := policy.matchesNamespace(pod)
		hasLabels := policy.selector.Matches(labels.Set(pod.Labels))
		hasOwnerKind := policy.matchesOwner(pod)

		if inNamespace && hasLabels && hasOwnerKind {
			return policy, policy.mode.mode != incidentv1alpha1.DrainModeSkip
		}
	}

	return compiledPodDrainPolicy{}, false
}
