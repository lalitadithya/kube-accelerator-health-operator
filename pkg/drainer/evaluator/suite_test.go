package evaluator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestEvaluator runs the specs of the drain evaluator.
func TestEvaluator(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Evaluator Suite")
}

// env is the API server that the specs share.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// names counts the objects that the specs create, so each object has a name of its own.
var names atomic.Int64

// uniqueName returns a name that starts with prefix and that no other object of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// createPolicy creates a PipelinePolicy with rules, and deletes it at the end of the spec.
func createPolicy(ctx context.Context, rules ...v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	policy := &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// loadPolicies loads the PipelinePolicies, and compiles their drain sections, as the drainer does at startup.
func loadPolicies(ctx context.Context) *pipelinepolicy.Policies {
	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())
	Expect(CompileSections(ctx, policies)).To(Succeed())

	return policies
}

// nodeMatch returns a match of one Node rule with expression.
func nodeMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// incidentMatch returns a match of one Incident rule with expression.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}

// drainRule returns a rule named name with match, and a drain section that moves the pods with podPolicies.
func drainRule(name string, match v1alpha1.Match, podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match,
		Drain: &v1alpha1.DrainSection{Enabled: true, Policies: podPolicies}}
}

// stopRule returns a rule named name with match, and a drain section that turns the drain off.
func stopRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Drain: &v1alpha1.DrainSection{Enabled: false}}
}

// withPriority gives the rule the priority.
func withPriority(rule v1alpha1.PipelineRule, priority int32) v1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// evict is a pod policy that evicts every pod.
var evict = v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}

// failures returns one open failure of each type with one impact: a device failure names a GPU, else it selects node-a.
func failures(types ...v1alpha1.IncidentType) []*v1alpha1.IncidentEntry {
	entries := make([]*v1alpha1.IncidentEntry, 0, len(types))
	for _, failureType := range types {
		entry := &v1alpha1.IncidentEntry{Type: failureType,
			Impact: []v1alpha1.Impact{{Reason: "GpuXidError", Agent: "gpu-health-monitor"}}}

		if failureType == v1alpha1.IncidentTypeDeviceFailed || failureType == v1alpha1.IncidentTypeDeviceDegraded {
			entry.Impact[0].Entity = &v1alpha1.EntitySelector{Kind: "GPU", Match: "GPU-0"}
		} else {
			entry.Selector = &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"}
		}

		entries = append(entries, entry)
	}

	return entries
}

// createNamespace creates a namespace with a unique name, which stays after the spec.
func createNamespace(ctx context.Context) string {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("ns")}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())

	return namespace.Name
}

// gpuKinds returns the GPU kind of a pod device mapper that records the devices of the resource nvidia.com/gpu.
func gpuKinds() devices.Kinds {
	return devices.Kinds{"GPU": {Devices: []devices.Device{{ResourceNames: []string{"nvidia.com/gpu"}}}}}
}

// onGPU gives the pod the device annotation of the pod device mapper, which lists the GPU gpu.
func onGPU(gpu string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["` + gpu +
			`"]}}`}
	}
}

// withGrace sets the termination grace period of the pod.
func withGrace(seconds int64) func(*corev1.Pod) {
	return func(pod *corev1.Pod) { pod.Spec.TerminationGracePeriodSeconds = new(seconds) }
}

// createPod creates a pod of the node with labels and options, and force-deletes it at the end of the spec.
func createPod(ctx context.Context, namespace, name, nodeName string, labels map[string]string,
	options ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: labels},
		Spec: corev1.PodSpec{NodeName: nodeName,
			Containers: []corev1.Container{{Name: "worker", Image: "busybox"}}},
	}

	for _, option := range options {
		option(pod)
	}

	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		err := env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
			metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
		if !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	})

	return pod
}
