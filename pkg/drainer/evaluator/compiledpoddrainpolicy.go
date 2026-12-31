package evaluator

import (
	"path/filepath"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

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
	// onlyDevicePods is true when a full drain moves only the pods of the policy that use a device of the kinds.
	// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig.DrainOnlyConfiguredDevicePods
	onlyDevicePods bool
}

// matchesNamespace reports whether one of the namespace globs of the policy matches the namespace of the pod.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodPolicyMatcher.Match
func (p compiledPodDrainPolicy) matchesNamespace(pod *corev1.Pod) bool {
	for _, namespace := range p.namespaces {
		if matches, _ := filepath.Match(namespace, pod.Namespace); matches {
			return true
		}
	}

	return false
}

// matchesOwner reports whether the kind of the controller of the pod is one of the owner kinds of the policy.
// NVSentinel: node-drainer/pkg/config/pod_policies.go: compiledPodDrainPolicy.matchesOwner
func (p compiledPodDrainPolicy) matchesOwner(pod *corev1.Pod) bool {
	if p.ownerKinds == nil {
		return true
	}

	controller := metav1.GetControllerOfNoCopy(pod)

	return controller != nil && p.ownerKinds[controller.Kind]
}
