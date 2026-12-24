//go:build e2e

package preflight

import (
	"fmt"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// Two pods of a stand-in PodGroup, one on each worker, run a stand-in check that waits for both peers of the gang.
var _ = Describe("The preflight checks of a gang", Ordered, func() {
	const podGroupName = "e2e-gang"

	var (
		namespace string
		pods      []string
	)

	BeforeAll(func(ctx SpecContext) {
		f.InstallCRD(ctx, podGroupGVK)
		allowPodGroups(ctx)

		nodeNames := f.SelectNodes(ctx, framework.Real, 2)

		f.UsePolicies(ctx, gangPolicy(), gangTest())
		namespace = createPrivilegedNamespace(ctx, gangPrefix)

		Eventually(ctx, func() ([]string, error) {
			return dryRunChecks(ctx, namespace, withPodGroup(podGroupName))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Equal([]string{gangCheck}), "the kube-apiserver does not call the webhook for a pod of %s", namespace)

		createPodGroup(ctx, namespace, podGroupName, len(nodeNames))

		for _, nodeName := range nodeNames {
			pods = append(pods, f.CreateGPUPods(ctx, namespace, nodeName, 1, withPodGroup(podGroupName))...)
		}
	})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: webhook injected per-container inheritance config on both pods
	It("adds the check of the Preflight rule, the gang volume, the gang variables, the records and the label to each "+
		"pod of the gang",
		func(ctx SpecContext) {
			gangID := fmt.Sprintf("%s-%s-%s", gangScheduler, namespace, podGroupName)

			for _, name := range pods {
				pod, err := f.GetPod(ctx, namespace, name)
				Expect(err).NotTo(HaveOccurred())
				Expect(initContainerNames(pod)).To(Equal([]string{gangCheck}), "the checks of the pod %s", name)

				gangConfigMapName := healthcache.GangConfigMap(pod)
				Expect(gangConfigMapName).To(Equal(gang.ConfigMapName(gangID)), "the gang volume of the pod %s", name)
				Expect(pod.Spec.InitContainers[0].Env).To(
					ContainElements(
						corev1.EnvVar{Name: "GANG_ID", Value: gangID},
						corev1.EnvVar{Name: "GANG_CONFIG_DIR", Value: gang.ConfigMapMountPath},
						corev1.EnvVar{Name: "GANG_TIMEOUT_SECONDS", Value: "600"},
						corev1.EnvVar{Name: "MASTER_PORT", Value: "29500"},
					),
					"the gang variables of the pod %s",
					name,
				)
				Expect(pod.Annotations).To(
					And(
						HaveKeyWithValue(incidentv1alpha1.PreflightRuleAnnotation, "e2e-preflight-gangs/gangs"),
						HaveKeyWithValue(incidentv1alpha1.PreflightPodGroupAnnotation, podGroupName),
						HaveKeyWithValue(incidentv1alpha1.PreflightChecksAnnotation, gangCheck),
					),
					"the records of the pod %s",
					name,
				)
				Expect(pod.Labels).To(HaveKeyWithValue(incidentv1alpha1.PreflightLabel, "true"), "the label of the pod %s", name)
			}
		})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: preflight init containers pass (exitCode=0)
	It("runs the check of each pod to its end before the workload starts: the check waits for both peers, and finds "+
		"the size of the gang and the rank of its pod",
		func(ctx SpecContext) {
			f.WaitForPodsRunning(ctx, namespace, pods)

			var messages []string

			for _, name := range pods {
				pod, err := f.GetPod(ctx, namespace, name)
				Expect(err).NotTo(HaveOccurred())
				Expect(pod.Status.InitContainerStatuses).To(
					ConsistOf(And(
						HaveField("Name", gangCheck),
						HaveField("State.Terminated.ExitCode", BeZero()),
					)),
					"the check of the pod %s passes",
					name,
				)

				messages = append(messages, pod.Status.InitContainerStatuses[0].State.Terminated.Message)
			}

			Expect(messages).To(ConsistOf("2/0", "2/1"))
		})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: gang ConfigMap has expected_count=2 and 2 peers
	It("creates the gang ConfigMap with the label of the webhook, with the size of the PodGroup and the peers of the "+
		"gang in the order of the names of the pods",
		func(ctx SpecContext) {
			var peers []string

			sortedPods := slices.Sorted(slices.Values(pods))
			addresses := map[string]string{}

			for _, name := range sortedPods {
				pod, err := f.GetPod(ctx, namespace, name)
				Expect(err).NotTo(HaveOccurred())

				addresses[name] = pod.Status.PodIP
				peers = append(peers, fmt.Sprintf("%s;%s;%d;%s", name, pod.Status.PodIP, len(peers), gangCheck))
			}

			configMap := gangConfigMapOf(ctx, namespace, pods[0])
			Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
			Expect(configMap.Labels).To(Equal(map[string]string{incidentv1alpha1.PreflightLabel: "true"}))
			Expect(configMap.Data).To(Equal(map[string]string{
				gang.DataKeyGangID:        fmt.Sprintf("%s-%s-%s", gangScheduler, namespace, podGroupName),
				gang.DataKeyExpectedCount: "2",
				gang.DataKeyPeers:         strings.Join(peers, "\n"),
				gang.DataKeyMasterAddr:    addresses[sortedPods[0]],
				gang.DataKeyMasterPort:    "29500",
			}))
		})

	// NVSentinel: tests/preflight_test.go: TestPreflightEndToEnd: gang ConfigMap is garbage-collected with PodGroup owner
	It("deletes the gang ConfigMap with its PodGroup", func(ctx SpecContext) {
		configMap := gangConfigMapOf(ctx, namespace, pods[0])

		podGroup := &unstructured.Unstructured{}
		podGroup.SetGroupVersionKind(podGroupGVK)
		Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: podGroupName}, podGroup)).To(Succeed())

		Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
		Expect(configMap.OwnerReferences).To(ConsistOf(metav1.OwnerReference{
			APIVersion: podGroupGVK.GroupVersion().String(),
			Kind:       podGroupGVK.Kind,
			Name:       podGroupName,
			UID:        podGroup.GetUID(),
		}))

		Expect(f.DeleteAndWait(ctx, podGroup)).To(Succeed())
		Expect(f.WaitForGone(ctx, configMap)).To(Succeed())
	})
})
