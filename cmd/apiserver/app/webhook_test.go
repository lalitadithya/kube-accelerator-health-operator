package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/preflight"
)

// post sends body to path of the apiserver as the user of config, with the content type of an AdmissionReview. It
// returns the status code and the body of the answer.
func post(ctx context.Context, config *rest.Config, path string, body []byte) (int, []byte) {
	GinkgoHelper()

	httpClient, err := rest.HTTPClientFor(config)
	Expect(err).NotTo(HaveOccurred())

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, config.Host+path, bytes.NewReader(body))
	Expect(err).NotTo(HaveOccurred())
	request.Header.Set("Content-Type", "application/json")

	response, err := httpClient.Do(request)
	Expect(err).NotTo(HaveOccurred())
	defer response.Body.Close()

	var answer bytes.Buffer
	_, err = answer.ReadFrom(response.Body)
	Expect(err).NotTo(HaveOccurred())

	return response.StatusCode, answer.Bytes()
}

// The apiserver serves the preflight admission webhook of the lifecycle stage on its secure port, with its
// certificate. The kube-apiserver calls a webhook with no credentials.
var _ = Describe("The preflight webhook of the apiserver", func() {
	It("answers an AdmissionReview at the path of the webhook with no credentials", func(ctx SpecContext) {
		pod, err := json.Marshal(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"}})
		Expect(err).NotTo(HaveOccurred())

		body, err := json.Marshal(admissionv1.AdmissionReview{
			TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
			Request: &admissionv1.AdmissionRequest{UID: "uid-anonymous", Namespace: "default",
				Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: pod}},
		})
		Expect(err).NotTo(HaveOccurred())

		code, answer := post(ctx, anonymous, preflight.Path, body)
		Expect(code).To(Equal(http.StatusOK), string(answer))

		review := admissionv1.AdmissionReview{}
		Expect(json.Unmarshal(answer, &review)).To(Succeed())
		Expect(review.Response).NotTo(BeNil())
		Expect(review.Response.UID).To(Equal(types.UID("uid-anonymous")))
		Expect(review.Response.Allowed).To(BeTrue())
		Expect(review.Response.Patch).To(BeEmpty())

		// The other paths still need a user with the rights.
		code, _ = post(ctx, anonymous, groupVersionPath+"/incidentreports", body)
		Expect(code).To(Equal(http.StatusForbidden))
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid non-GPU pod returns allowed without patch
	// A MutatingWebhookConfiguration sends the pods of one namespace to the webhook of the apiserver, with the CA of its
	// certificate. The chart has no such configuration yet. A second webhook of the configuration fails for a probe pod,
	// so the spec knows when the API server reads the configuration. Then a pod that the webhook admits proves the call.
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

// podWebhook returns a webhook that the API server calls at url for the creation of each pod of the namespace that
// objects selects. A failure of the call refuses the pod. The CA of the apiserver checks the certificate.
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
