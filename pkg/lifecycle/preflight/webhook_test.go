package preflight

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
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

// post sends body to the handler of the webhook, as the apiserver serves it at Path. It returns the HTTP response and
// the AdmissionReview that the response holds.
func post(body []byte) (*httptest.ResponseRecorder, admissionv1.AdmissionReview) {
	GinkgoHelper()

	req := httptest.NewRequest(http.MethodPost, Path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	NewWebhook().Handler().ServeHTTP(rec, req)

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

var _ = Describe("The preflight webhook", func() {
	// NVSentinel: preflight/pkg/webhook/handler_test.go: TestHandleMutate/invalid body returns 400
	// A deliberate difference: the admission handler of controller-runtime answers a body that it cannot decode with
	// the HTTP status 200. Its AdmissionReview denies the request with the code 400.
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
