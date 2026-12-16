//go:build e2e

package drainer

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies
var _ = Describe("The pod policies", Ordered, func() {
	// prefix starts the name of the namespace of the pods. The pod policies select the namespace with the pattern
	// `<prefix>-*`.
	const prefix = "e2e-pod-policies"

	var node, namespace string

	// pods are the pods of the workloads of the spec, one pod for each workload.
	var pods map[string]string

	BeforeAll(func(ctx SpecContext) {
		namespace = f.CreateNamespace(ctx, prefix, nil)
		pods = map[string]string{}

		// The pod policies of nd-pod-policies.yaml. The first pod policy that selects a pod decides its mode, so the
		// pod with the labels protected=yes and role=overlap waits for its completion.
		f.UsePolicies(ctx, policyControllers, quarantinePolicy(nil), drainPolicy(drainRule(
			v1alpha1.PodPolicy{
				Namespaces:  []string{prefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"protected": "yes"}},
				Mode:        v1alpha1.DrainModeWaitForCompletion,
			},
			v1alpha1.PodPolicy{
				Namespaces: []string{prefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key: "role", Operator: metav1.LabelSelectorOpIn, Values: []string{"worker", "overlap"},
				}}},
				Mode: v1alpha1.DrainModeEvict,
			},
			v1alpha1.PodPolicy{
				Namespaces:  []string{prefix + "-*"},
				PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "bounded"}},
				Mode:        v1alpha1.DrainModeDeleteAfterTimeout,
				Timeout:     &metav1.Duration{Duration: deleteTimeout},
			},
		)))

		node = selectNode(ctx, framework.KWOK)

		for workload, labels := range map[string]map[string]string{
			"immediate": {"role": "worker"},
			"protected": {"role": "overlap", "protected": "yes"},
			"bounded":   {"role": "bounded"},
			"unmatched": nil,
		} {
			pods[workload] = f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{Labels: labels})[0]
		}

		for _, name := range pods {
			f.WaitForPodsRunning(ctx, namespace, []string{name})
		}

		// NVSentinel restarts node-drainer here, so that its informer has the labels of the pods. The drainer gets
		// the labels from its watch of the pods, so the spec does not restart it.
	})

	// NVSentinel: node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies: policies isolate workloads and survive a drainer restart
	It("isolates the workloads, and the drain continues after a restart of the drainer", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))

		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		f.WaitForPodsDeleted(ctx, namespace, []string{pods["immediate"]})
		expectPodsRunning(ctx, namespace, pods["unmatched"], pods["protected"], pods["bounded"])

		Expect(f.RestartControllers(ctx, framework.Drainer)).To(Succeed())
		f.WaitForPodsDeleted(ctx, namespace, []string{pods["bounded"]})
		expectPodsRunning(ctx, namespace, pods["unmatched"], pods["protected"])
		Expect(f.Condition(ctx, node, v1alpha1.ConditionDrained)).To(HaveField("Reason", v1alpha1.ReasonInProgress),
			"the drain must wait for the protected workload")

		// The drain must see the end of the protected workload, with no eviction and no deletion of its pod.
		completePod(ctx, namespace, pods["protected"])
		f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		expectPodsRunning(ctx, namespace, pods["unmatched"])

		protected, err := f.GetPod(ctx, namespace, pods["protected"])
		Expect(err).NotTo(HaveOccurred())
		Expect(protected.DeletionTimestamp).To(BeNil())
		Expect(protected.Status.Phase).To(Equal(corev1.PodSucceeded))
	})
})
