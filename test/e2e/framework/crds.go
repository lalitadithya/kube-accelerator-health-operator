package framework

import (
	"context"
	"fmt"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// InstallCRD creates the CRD of a namespaced stand-in kind for the spec, and waits until the API server serves it.
func (f *Framework) InstallCRD(ctx context.Context, gvk schema.GroupVersionKind) {
	ginkgo.GinkgoHelper()

	resource, _ := meta.UnsafeGuessKindToResource(gvk)
	plural := resource.Resource
	anyObjectSchema := apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true)}
	crd := toUnstructured(&apiextensionsv1.CustomResourceDefinition{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiextensionsv1.SchemeGroupVersion.String(),
			Kind:       "CustomResourceDefinition",
		},
		ObjectMeta: metav1.ObjectMeta{Name: plural + "." + gvk.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: gvk.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   plural,
				Kind:     gvk.Kind,
				ListKind: gvk.Kind + "List",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    gvk.Version,
				Served:  true,
				Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{
					Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
				},
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type:       "object",
						Properties: map[string]apiextensionsv1.JSONSchemaProps{"spec": anyObjectSchema, "status": anyObjectSchema},
					},
				},
			}},
		},
	})

	gomega.Expect(f.DeleteAndWait(ctx, crd.DeepCopy())).To(gomega.Succeed())
	gomega.Expect(f.Client.Create(ctx, crd.DeepCopy(), client.FieldOwner(FieldOwner))).To(gomega.Succeed())

	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(f.DeleteAndWait(ctx, crd.DeepCopy())).To(gomega.Succeed())
	})

	isEstablished := gomega.And(
		gomega.HaveKeyWithValue("type", "Established"),
		gomega.HaveKeyWithValue("status", "True"),
	)

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		established := crd.DeepCopy()
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(established), established)).To(gomega.Succeed())

		conditions, _, err := unstructured.NestedSlice(established.Object, "status", "conditions")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(conditions).To(gomega.ContainElement(isEstablished))
	}).
		WithTimeout(Timeout).
		WithPolling(Interval).
		Should(gomega.Succeed(), "the API server does not serve %s", gvk)
}

// toUnstructured converts a typed object to an unstructured object with no status, for a group that the scheme lacks.
func toUnstructured(obj runtime.Object) *unstructured.Unstructured {
	ginkgo.GinkgoHelper()

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	object := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(object.Object, "status")
	unstructured.RemoveNestedField(object.Object, "metadata", "creationTimestamp")

	return object
}

// AllowValidation gives the validation controller and the cache the rights on the kind in its namespace, as runners do.
func (f *Framework) AllowValidation(ctx context.Context, gvk schema.GroupVersionKind) {
	ginkgo.GinkgoHelper()

	resource, _ := meta.UnsafeGuessKindToResource(gvk)
	plural := resource.Resource
	rights := map[string][]string{
		ServiceAccountOf(sharedtypes.ValidationController): {"create", "patch", "delete"},
		ControllerManager: {"list", "watch"},
	}
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: "e2e-validation-" + plural,
			Labels: map[string]string{
				incidentv1alpha1.AggregateToValidationLabel: incidentv1alpha1.AggregateToValidationLabelValue,
			},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{gvk.Group},
			Resources: []string{plural},
			Verbs:     []string{"list", "watch", "create", "patch", "delete"},
		}},
	}

	gomega.Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(gomega.Succeed())
	gomega.Expect(f.Client.Create(ctx, role.DeepCopy(), client.FieldOwner(FieldOwner))).To(gomega.Succeed())

	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(gomega.Succeed())
	})

	for serviceAccount, verbs := range rights {
		user := fmt.Sprintf("system:serviceaccount:%s:%s", sharedtypes.ReleaseNamespace, serviceAccount)

		for _, verb := range verbs {
			gomega.Eventually(ctx, func(g gomega.Gomega) {
				review := &authorizationv1.SubjectAccessReview{
					Spec: authorizationv1.SubjectAccessReviewSpec{
						User: user,
						ResourceAttributes: &authorizationv1.ResourceAttributes{
							Namespace: sharedtypes.ReleaseNamespace,
							Verb:      verb,
							Group:     gvk.Group,
							Resource:  plural,
						},
					},
				}
				g.Expect(f.Client.Create(ctx, review)).To(gomega.Succeed())
				g.Expect(review.Status.Allowed).To(gomega.BeTrue(), "%s cannot %s %s: %s", user, verb, plural, review.Status.Reason)
			}).
				WithTimeout(Timeout).
				WithPolling(Interval).
				Should(gomega.Succeed())
		}
	}
}
