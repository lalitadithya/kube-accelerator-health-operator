package preflight

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// admissionReview returns the body of an AdmissionReview of the creation of pod, as the API server sends it.
func admissionReview(pod *corev1.Pod, uid types.UID, namespace string) []byte {
	GinkgoHelper()

	raw, err := json.Marshal(pod)
	Expect(err).NotTo(HaveOccurred())

	body, err := json.Marshal(admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request: &admissionv1.AdmissionRequest{
			UID:       uid,
			Namespace: namespace,
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	return body
}

// post posts body to the path of the webhook on a webhook server where Register serves it, as the lifecycle binary
// does, and returns the HTTP response and the AdmissionReview that it holds.
func post(body []byte) (*httptest.ResponseRecorder, admissionv1.AdmissionReview) {
	GinkgoHelper()

	server := webhook.NewServer(webhook.Options{})
	NewWebhook().Register(server)

	req := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	server.WebhookMux().ServeHTTP(rec, req)

	var review admissionv1.AdmissionReview
	Expect(json.Unmarshal(rec.Body.Bytes(), &review)).To(Succeed())
	Expect(review.Response).NotTo(BeNil())

	return rec, review
}

// gpuPod returns a pod that requests GPUs.
func gpuPod() *corev1.Pod {
	return &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "train",
				Image: "train:latest",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
				},
			}},
		},
	}
}

// serveWebhook serves the webhook with TLS on a free local port until the spec ends, as the webhook server of the
// lifecycle binary does. It returns the URL of the webhook and the CA bundle that verifies the server.
func serveWebhook() (string, []byte) {
	GinkgoHelper()

	certPEM, keyPEM, err := certutil.GenerateSelfSignedCertKey("127.0.0.1", []net.IP{net.ParseIP("127.0.0.1")}, nil)
	Expect(err).NotTo(HaveOccurred())

	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	Expect(err).NotTo(HaveOccurred())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	port := listener.Addr().(*net.TCPAddr).Port
	Expect(listener.Close()).To(Succeed())

	server := webhook.NewServer(webhook.Options{
		Host: "127.0.0.1",
		Port: port,
		TLSOpts: []func(*tls.Config){func(c *tls.Config) {
			c.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &certificate, nil }
			c.NextProtos = []string{"http/1.1"}
		}},
	})
	NewWebhook().Register(server)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(server.Start(ctx)).To(Succeed())
	}()
	DeferCleanup(func() {
		cancel()
		<-done
	})

	Eventually(func() error { return server.StartedChecker()(nil) }).Should(Succeed())

	return fmt.Sprintf("https://127.0.0.1:%d%s", port, Path), certPEM
}

// webhookRequests returns the number of requests that the webhook servers of the process answered on the path of
// the webhook, from the metrics of controller-runtime.
func webhookRequests() float64 {
	GinkgoHelper()

	families, err := ctrlmetrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())

	total := 0.0

	for _, family := range families {
		if family.GetName() != "controller_runtime_webhook_requests_total" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "webhook" && label.GetValue() == Path {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}

	return total
}

var _ = Describe("The preflight webhook", func() {
	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/valid non-GPU pod returns allowed without patch
	// The API server calls the webhook for the creation of a pod, through a MutatingWebhookConfiguration, as the
	// lifecycle binary would serve it. No MutatingWebhookConfiguration of the chart sends pods to it yet.
	It("admits a pod unchanged when the API server calls it", func(ctx SpecContext) {
		namespace := "preflight-" + utilrand.String(6)
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
		Expect(env.Client.Create(ctx, ns)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, ns))).To(Succeed())
		})

		url, caBundle := serveWebhook()
		configuration := &admissionregistrationv1.MutatingWebhookConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: namespace},
			Webhooks: []admissionregistrationv1.MutatingWebhook{{
				Name:         "preflight.accelerator-health.node.x-k8s.io",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{URL: &url, CABundle: caBundle},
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
				FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
				SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
				AdmissionReviewVersions: []string{"v1"},
			}},
		}
		Expect(env.Client.Create(ctx, configuration)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configuration))).To(Succeed())
		})

		newPod := func() *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: namespace},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx"}}},
			}
		}

		// The API server calls the webhook once it reads the configuration.
		Eventually(func(g Gomega) {
			before := webhookRequests()
			g.Expect(env.Client.Create(ctx, newPod(), client.DryRunAll)).To(Succeed())
			g.Expect(webhookRequests()).To(BeNumerically(">", before))
		}).Should(Succeed())

		before := webhookRequests()
		pod := newPod()
		Expect(env.Client.Create(ctx, pod)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)))).To(Succeed())
		})

		Expect(webhookRequests()).To(Equal(before + 1))
		Expect(pod.Spec.InitContainers).To(BeEmpty())
		Expect(pod.Spec.Volumes).To(BeEmpty())
		Expect(pod.Spec.Containers).To(HaveLen(1))
		Expect(pod.Spec.Containers[0].Name).To(Equal("web"))
		Expect(pod.Spec.Containers[0].Image).To(Equal("nginx"))
		Expect(pod.Spec.Containers[0].Env).To(BeEmpty())
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/invalid body returns 400
	// A deliberate difference: the webhook server of controller-runtime answers a body that it cannot decode with an
	// AdmissionReview that denies the request with the code 400, and the HTTP status 200.
	It("denies a request whose body is not an AdmissionReview with the code 400", func() {
		rec, review := post([]byte("not-json"))

		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(review.Response.Allowed).To(BeFalse())
		Expect(review.Response.Result).NotTo(BeNil())
		Expect(review.Response.Result.Code).To(Equal(int32(http.StatusBadRequest)))
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/invalid pod JSON returns not allowed
	// As in NVSentinel, the object reads as a pod with no fields, which the webhook admits.
	It("admits a request whose object is not a pod spec", func() {
		rec, review := post([]byte(`{
			"apiVersion": "admission.k8s.io/v1",
			"kind": "AdmissionReview",
			"request": {
				"uid": "uid-3",
				"namespace": "default",
				"object": {"not": "a pod spec"}
			}
		}`))

		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(review.Response.Allowed).To(BeTrue())
		Expect(review.Response.Patch).To(BeEmpty())
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/nil request returns allowed
	It("admits a review with no request", func() {
		body, err := json.Marshal(admissionv1.AdmissionReview{
			TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		})
		Expect(err).NotTo(HaveOccurred())

		rec, review := post(body)

		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(review.Response.Allowed).To(BeTrue())
	})

	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/response UID matches request
	// The scaffold admits each pod unchanged, also a pod that requests GPUs.
	It("answers with the UID of the request, with no patch", func() {
		rec, review := post(admissionReview(gpuPod(), "test-uid-abc", "default"))

		Expect(rec.Code).To(Equal(http.StatusOK))
		Expect(review.Response.UID).To(Equal(types.UID("test-uid-abc")))
		Expect(review.Response.Allowed).To(BeTrue())
		Expect(review.Response.Patch).To(BeEmpty())
	})
})
