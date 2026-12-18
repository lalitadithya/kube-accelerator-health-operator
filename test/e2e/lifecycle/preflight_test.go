//go:build e2e

package lifecycle

import (
	"context"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// podGroupGVK is the kind of the stand-in PodGroup, with spec.minMember as the PodGroup of KAI. The environment has no
// gang scheduler, so the specs install its CRD. A pod with podGroupAnnotation is in the PodGroup of that name.
var podGroupGVK = schema.GroupVersionKind{Group: "e2e.accelerator-health.node.x-k8s.io", Version: "v1alpha1",
	Kind: "PodGroup"}

// podGroupResource is the plural name of the stand-in PodGroup.
const podGroupResource = "podgroups"

// podGroupAnnotation names the PodGroup of a pod, as the annotation scheduling.run.ai/pod-group of KAI.
const podGroupAnnotation = framework.TestLabelPrefix + "pod-group"

// gangScheduler is the name of the gang scheduler of preflightPolicy, which starts the IDs of its gangs.
const gangScheduler = "e2e"

// The keys of the ConfigMap of a gang in NVSentinel. The prototype defines no format for it yet.
const (
	gangKeyID            = "gang_id"
	gangKeyExpectedCount = "expected_count"
	gangKeyPeers         = "peers"
	gangKeyMasterAddr    = "master_addr"
	gangKeyMasterPort    = "master_port"
)

// preflightChecks are the ValidationTests of the Preflight rule, as the two init containers of the preflight
// configuration of the test of NVSentinel.
var preflightChecks = []string{"e2e-preflight-check-1", "e2e-preflight-check-2"}

// podTest returns a ValidationTest with a Pod template, as a check of the preflight of NVSentinel. Its container has
// the name of the test, and exits 0.
func podTest(name string) *v1alpha1.ValidationTest {
	GinkgoHelper()

	return validationTest(name, v1alpha1.ValidationTestSpec{}, map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec": map[string]any{"containers": []any{map[string]any{
			"name": name, "image": testImage, "command": []any{"sh", "-c", "true"},
		}}},
	})
}

// preflightPolicy returns a LifecyclePolicy with a Preflight rule, as the preflight configuration of the test of
// NVSentinel. The rule selects the pods of the namespaces that match the glob pattern. It runs preflightChecks, and
// finds the gangs from the stand-in PodGroups.
func preflightPolicy(namespacePattern string) *v1alpha1.LifecyclePolicy {
	tests := make([]v1alpha1.ValidationTestReference, 0, len(preflightChecks))
	for _, name := range preflightChecks {
		tests = append(tests, v1alpha1.ValidationTestReference{Name: name})
	}

	return &v1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-preflight"},
		Spec: v1alpha1.LifecyclePolicySpec{Rules: []v1alpha1.LifecycleRule{{
			Name:    "gang-workloads",
			Trigger: v1alpha1.LifecycleTriggerPreflight,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{
				{Kind: v1alpha1.RuleKindPod, Namespace: namespacePattern, Expression: "true"},
			}},
			Tests: tests,
			GangDiscovery: &v1alpha1.GangDiscovery{
				Type:           v1alpha1.GangDiscoveryPodGroup,
				Timeout:        metav1.Duration{Duration: 10 * time.Minute},
				Name:           gangScheduler,
				AnnotationKeys: []string{podGroupAnnotation},
				PodGroupGVR: &v1alpha1.GroupVersionResource{Group: podGroupGVK.Group, Version: podGroupGVK.Version,
					Resource: podGroupResource},
				MinCountExpr: "podGroup.spec.minMember",
			},
		}}},
	}
}

// The preflight test of NVSentinel creates a gang of two pods on two real nodes, in a namespace that enables preflight.
// The webhook adds the checks to the pods as init containers, and the gang controller writes the peers of the gang to a
// ConfigMap. Here a stand-in PodGroup replaces the PodGroup of KAI.
var _ = Describe("The preflight checks", Ordered, func() {
	const podGroupName = "e2e-gang"

	// prefix starts the name of the namespace of the gang. The Preflight rule selects the namespace with the pattern
	// `<prefix>-*`.
	const prefix = "e2e-preflight"

	var (
		namespace string
		pods      []string
	)

	BeforeAll(func(ctx SpecContext) {
		installCRD(ctx, podGroupGVK, podGroupResource)

		nodes := f.SelectNodes(ctx, framework.Real, 2)

		policies := []client.Object{preflightPolicy(prefix + "-*")}
		for _, name := range preflightChecks {
			policies = append(policies, podTest(name))
		}

		f.UsePolicies(ctx, []string{framework.Lifecycle}, policies...)
		namespace = f.CreateNamespace(ctx, prefix, nil)

		podGroup := &unstructured.Unstructured{}
		podGroup.SetGroupVersionKind(podGroupGVK)
		podGroup.SetNamespace(namespace)
		podGroup.SetName(podGroupName)
		Expect(unstructured.SetNestedField(podGroup.Object, int64(len(nodes)), "spec", "minMember")).To(Succeed())
		Expect(f.Client.Create(ctx, podGroup, client.FieldOwner(framework.FieldOwner))).To(Succeed())

		for _, node := range nodes {
			pods = append(pods, f.CreatePods(ctx, namespace, node, 1, framework.PodOptions{
				Annotations: map[string]string{podGroupAnnotation: podGroupName},
			})...)
		}
	})

	// NVSentinel: preflight_test.go: TestPreflightEndToEnd: webhook injected per-container inheritance config on both pods
	// BLOCKED: The preflight webhook admits each pod unchanged (pkg/lifecycle/preflight/webhook.go:39). The apiserver
	// serves it, but the chart registers no MutatingWebhookConfiguration for it. The webhook must add the checks of the
	// Preflight rules to the pods. The chart must register it with the CA bundle of the certificate of the apiserver.
	// The checks of the prototype do not inherit the environment and the volume mounts of the workload, as
	// examples/validationtest.yaml says.
	PIt("adds the checks of the Preflight rule and the gang volume to each pod of the gang", func(ctx SpecContext) {
		for _, name := range pods {
			pod, err := f.GetPod(ctx, namespace, name)
			Expect(err).NotTo(HaveOccurred())
			Expect(pod.Spec.InitContainers).To(ContainElements(HaveField("Name", preflightChecks[0]),
				HaveField("Name", preflightChecks[1])), "the init containers of the pod %s", name)
			Expect(pod.Spec.Volumes).To(ContainElement(HaveField("Name", gang.GangConfigVolumeName)),
				"the volumes of the pod %s", name)
		}
	})

	// NVSentinel: preflight_test.go: TestPreflightEndToEnd: preflight init containers pass (exitCode=0)
	// BLOCKED: The preflight webhook admits each pod unchanged (pkg/lifecycle/preflight/webhook.go:39), so the pods
	// have no checks. The webhook must add the checks of the Preflight rules to the pods as init containers.
	PIt("runs the checks to their end before the workload starts", func(ctx SpecContext) {
		f.WaitForPodsRunning(ctx, namespace, pods)

		for _, name := range pods {
			pod, err := f.GetPod(ctx, namespace, name)
			Expect(err).NotTo(HaveOccurred())

			for _, check := range preflightChecks {
				Expect(pod.Status.InitContainerStatuses).To(ContainElement(And(HaveField("Name", check),
					HaveField("State.Terminated.ExitCode", BeZero()))),
					"the check %s of the pod %s passes", check, name)
			}
		}
	})

	// NVSentinel: preflight_test.go: TestPreflightEndToEnd: gang ConfigMap has expected_count=2 and 2 peers
	// BLOCKED: The gang controller only logs the gang pods (pkg/lifecycle/gang/controller.go:92). It must write the
	// peers of each gang to the ConfigMap of the gang volume. The prototype defines no keys for that ConfigMap, so the
	// spec uses the keys of NVSentinel. The chart must also let the lifecycle controller read the PodGroups.
	PIt("writes the peers of the gang to the ConfigMap of the gang", func(ctx SpecContext) {
		configMap := gangConfigMap(ctx, namespace, pods[0])

		Eventually(ctx, func(g Gomega) {
			g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
			g.Expect(configMap.Data).To(HaveKeyWithValue(gangKeyID,
				fmt.Sprintf("%s-%s-%s", gangScheduler, namespace, podGroupName)))
			g.Expect(configMap.Data).To(HaveKeyWithValue(gangKeyExpectedCount, fmt.Sprint(len(pods))))
			g.Expect(strings.Split(strings.TrimSpace(configMap.Data[gangKeyPeers]), "\n")).To(HaveLen(len(pods)))
			g.Expect(configMap.Data).To(HaveKeyWithValue(gangKeyMasterAddr, Not(BeEmpty())))
			g.Expect(configMap.Data).To(HaveKeyWithValue(gangKeyMasterPort, Not(BeEmpty())))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	})

	// NVSentinel: preflight_test.go: TestPreflightEndToEnd: gang ConfigMap is garbage-collected with PodGroup owner
	// BLOCKED: The gang controller only logs the gang pods (pkg/lifecycle/gang/controller.go:92). It must create the
	// ConfigMap of each gang, with the PodGroup of the gang as its owner.
	PIt("deletes the ConfigMap of the gang with its PodGroup", func(ctx SpecContext) {
		configMap := gangConfigMap(ctx, namespace, pods[0])

		podGroup := &unstructured.Unstructured{}
		podGroup.SetGroupVersionKind(podGroupGVK)
		Expect(f.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podGroupName}, podGroup)).
			To(Succeed())

		Eventually(ctx, func(g Gomega) {
			g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)).To(Succeed())
			g.Expect(configMap.OwnerReferences).To(ContainElement(And(
				HaveField("APIVersion", podGroupGVK.GroupVersion().String()), HaveField("Kind", podGroupGVK.Kind),
				HaveField("Name", podGroupName), HaveField("UID", podGroup.GetUID()))))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(f.DeleteAndWait(ctx, podGroup)).To(Succeed())
		Expect(f.WaitForGone(ctx, configMap)).To(Succeed())
	})
})

// gangConfigMap returns the ConfigMap of the gang volume of the pod, with its name and namespace only. The webhook adds
// the volume when the API server admits the pod, so the volume does not change after.
func gangConfigMap(ctx context.Context, namespace, pod string) *corev1.ConfigMap {
	GinkgoHelper()

	p, err := f.GetPod(ctx, namespace, pod)
	Expect(err).NotTo(HaveOccurred())

	for _, volume := range p.Spec.Volumes {
		if volume.Name == gang.GangConfigVolumeName && volume.ConfigMap != nil {
			return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: volume.ConfigMap.Name}}
		}
	}

	Fail(fmt.Sprintf("The pod %s/%s has no gang volume with a ConfigMap", namespace, pod))

	return nil
}
