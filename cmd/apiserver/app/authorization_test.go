package app_test

import (
	"context"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// allowUser gives user a ClusterRole that allows attributes, by their name if set, and waits until envtest allows it.
func allowUser(ctx context.Context, user string, attributes authorizationv1.ResourceAttributes) {
	GinkgoHelper()

	rule := rbacv1.PolicyRule{
		APIGroups: []string{attributes.Group},
		Resources: []string{attributes.Resource},
		Verbs:     []string{attributes.Verb},
	}

	hasSubresource := attributes.Subresource != ""
	if hasSubresource {
		rule.Resources = []string{attributes.Resource + "/" + attributes.Subresource}
	}

	hasName := attributes.Name != ""
	if hasName {
		rule.ResourceNames = []string{attributes.Name}
	}

	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		Rules:      []rbacv1.PolicyRule{rule},
	}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     user,
		},
		Subjects: []rbacv1.Subject{{
			Kind:     rbacv1.UserKind,
			APIGroup: rbacv1.GroupName,
			Name:     user,
		}},
	}

	for _, object := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(env.Client.Delete, object)
	}

	allowed := func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{
			Spec: authorizationv1.SubjectAccessReviewSpec{
				User:               user,
				ResourceAttributes: &attributes,
			},
		}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}

	Eventually(ctx, allowed).Should(Succeed())
}

var _ = Describe("The authorization of the requests of the API of the Incidents", func() {
	It("sends no SubjectAccessReview for the second Incident of a controller: the check of all the Incidents allows it",
		func(ctx SpecContext) {
			var reviews atomic.Int32

			reviewServer, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{
					MongoDB: replicaSet,
					Reviews: &reviews,
				},
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(reviewServer.Stop)

			reviewAdmin, err := reviewServer.AdminConfig(ctx, env, "reviews-admin")
			Expect(err).NotTo(HaveOccurred())

			first := createIncident(ctx, apiServerClient(reviewAdmin), "reviews-first")
			second := createIncident(ctx, apiServerClient(reviewAdmin), "reviews-second")

			allowUser(ctx, "reviews-controller", authorizationv1.ResourceAttributes{
				Group:       incidentv1alpha1.APIGroupName,
				Resource:    "incidents",
				Subresource: "status",
				Verb:        "patch",
			})
			controller := incidentsClient(userConfig(reviewServer, "reviews-controller"))
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1},
			}

			applyStatus(ctx, controller, first, "quarantine", quarantineStatus)
			firstReviews := reviews.Load()
			Expect(firstReviews).To(BeNumerically(">", 0), "the first Incident needs a review")

			applyStatus(ctx, controller, second, "quarantine", quarantineStatus)
			Expect(reviews.Load()).To(Equal(firstReviews), "the second Incident needs no review")
		})

	It("allows a user whose rule names one Incident only on that Incident", func(ctx SpecContext) {
		createIncident(ctx, apiServerClient(incidentsAdmin), "named-allowed")
		createIncident(ctx, apiServerClient(incidentsAdmin), "named-other")

		allowUser(ctx, "named-reader", authorizationv1.ResourceAttributes{
			Group:    incidentv1alpha1.APIGroupName,
			Resource: "incidents",
			Name:     "named-allowed",
			Verb:     "get",
		})
		reader := incidentsClient(userConfig(incidentsServer, "named-reader"))

		Expect(reader.Get(ctx, client.ObjectKey{Name: "named-allowed"}, &incidentv1alpha1.Incident{})).To(Succeed())

		err := reader.Get(ctx, client.ObjectKey{Name: "named-other"}, &incidentv1alpha1.Incident{})
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})
})
