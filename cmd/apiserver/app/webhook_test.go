package app_test

import (
	"context"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// The preflight webhook of the lifecycle stage, which the apiserver serves on its secure port with no credentials.
var _ = Describe("The preflight webhook of the apiserver", func() {
	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid non-GPU pod returns allowed without patch
	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/response UID matches request
	It("admits a pod unchanged when the API server calls it", func(ctx SpecContext) {
		namespace := "preflight-" + utilrand.String(6)
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
		Expect(env.Client.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, ns))).To(Succeed())
		})

		url := admin.Host + preflight.Path
		unreachable := "https://127.0.0.1:1/probe"
		probe := map[string]string{"probe": "true"}
		configuration := &admissionregistrationv1.MutatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: namespace},
			Webhooks: []admissionregistrationv1.MutatingWebhook{
				podWebhook("preflight.accelerator-health.node.x-k8s.io", url, namespace, &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "probe", Operator: metav1.LabelSelectorOpDoesNotExist}}}),
				podWebhook("probe.accelerator-health.node.x-k8s.io", unreachable, namespace,
					&metav1.LabelSelector{MatchLabels: probe}),
			},
		}
		Expect(env.Client.Create(ctx, configuration)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configuration))).To(Succeed())
		})

		newPod := func(labels map[string]string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: namespace, Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx"}}},
			}
		}

		Eventually(func() string {
			err := env.Client.Create(ctx, newPod(probe), client.DryRunAll)
			if err == nil {
				return ""
			}

			return err.Error()
		}).Should(ContainSubstring("probe.accelerator-health.node.x-k8s.io"))

		pod := newPod(nil)
		Expect(env.Client.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		})

		Expect(pod.Spec.InitContainers).To(BeEmpty())
		Expect(pod.Spec.Volumes).To(BeEmpty())
		Expect(pod.Spec.Containers).To(HaveLen(1))
		Expect(pod.Spec.Containers[0].Name).To(Equal("web"))
		Expect(pod.Spec.Containers[0].Image).To(Equal("nginx"))
		Expect(pod.Spec.Containers[0].Env).To(BeEmpty())
	})
})

// podWebhook returns a webhook that the API server calls at url for each new pod of namespace that objects selects.
func podWebhook(name, url, namespace string, objects *metav1.LabelSelector) admissionregistrationv1.MutatingWebhook {
	return admissionregistrationv1.MutatingWebhook{
		Name:         name,
		ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: readCA()},
		Rules: []admissionregistrationv1.RuleWithOperations{{
			Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
			Rule: admissionregistrationv1.Rule{
				APIGroups:   []string{""},
				APIVersions: []string{"v1"},
				Resources:   []string{"pods"},
			},
		}},
		NamespaceSelector: &metav1.LabelSelector{
			MatchLabels: map[string]string{corev1.LabelMetadataName: namespace},
		},
		ObjectSelector:          objects,
		FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
		SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
		AdmissionReviewVersions: []string{"v1"},
	}
}

// readCA returns the CA bundle that the clients of the specs trust: the self-signed certificate of the apiservers.
func readCA() []byte {
	return []byte(strings.TrimSpace(string(admin.CAData)) + "\n")
}
