package kubeclient

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiserverv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

var _ = Describe("The scheme of the clients of the pipeline", func() {
	It("is the scheme of today when the Incidents do not come from the apiserver", func() {
		today := runtime.NewScheme()
		Expect(clientgoscheme.AddToScheme(today)).To(Succeed())
		Expect(v1alpha1.AddToScheme(today)).To(Succeed())

		Expect(NewScheme(false).AllKnownTypes()).To(Equal(today.AllKnownTypes()))
	})

	DescribeTable("has the Incidents in the group of the apiserver, and the other types in their own groups, when the "+
		"Incidents come from the apiserver",
		func(obj runtime.Object, gvk any) {
			Expect(apiutil.GVKForObject(obj, NewScheme(true))).To(Equal(gvk))
		},
		Entry("Incident", &v1alpha1.Incident{}, apiserverv1alpha1.SchemeGroupVersion.WithKind("Incident")),
		Entry("IncidentList", &v1alpha1.IncidentList{}, apiserverv1alpha1.SchemeGroupVersion.WithKind("IncidentList")),
		Entry("PipelinePolicy", &v1alpha1.PipelinePolicy{}, v1alpha1.GroupVersion.WithKind("PipelinePolicy")),
		Entry("RemediationRequest", &v1alpha1.RemediationRequest{},
			v1alpha1.GroupVersion.WithKind("RemediationRequest")),
		Entry("ValidationRequest", &v1alpha1.ValidationRequest{}, v1alpha1.GroupVersion.WithKind("ValidationRequest")),
		Entry("Node", &corev1.Node{}, corev1.SchemeGroupVersion.WithKind("Node")),
	)

	// The stages create the requests of an Incident with the controller reference of the scheme, so the reference
	// follows the group of the Incidents.
	It("gives the requests of an Incident a controller reference to the Incident of the apiserver", func() {
		incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: "uid-1"}}
		request := &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: "node-1-a1"}}

		Expect(controllerutil.SetControllerReference(incident, request, NewScheme(true))).To(Succeed())
		Expect(request.OwnerReferences).To(ConsistOf(And(
			HaveField("APIVersion", "apiserver.accelerator-health.node.x-k8s.io/v1alpha1"),
			HaveField("Kind", "Incident"), HaveField("Name", "node-1"), HaveField("UID", incident.UID))))
	})
})
