package app_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// create creates object, and deletes it at the end of the spec.
func create(ctx context.Context, object client.Object) {
	GinkgoHelper()

	Expect(env.Client.Create(ctx, object)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed()) })
}

// The start of the controller-manager with each controller, and the choice of the controllers of --controllers.
var _ = Describe("The controller-manager", func() {
	It("starts each controller of the default --controllers, and gets ready: the shared cache syncs each kind with the "+
		"RBAC of the chart",
		func() {
			startReplica(
				"--leader-elect=false",
				"--log-collector-pod-file="+writePodFile(
					"apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: collector\n    image: busybox\n",
				),
			)
		})

	It("runs only the controllers of --controllers: the incident controller deletes an Incident, and the quarantine "+
		"controller cordons no node", func(ctx SpecContext) {
		create(ctx, breakerPolicy("controllers-policy"))
		createFailedNode(ctx, "controllers-failed-node", xidReason)

		startReplica("--controllers=incident", "--leader-elect=false")

		expectDeletedByTTL(ctx, "controllers-released-node")
		Consistently(cordonedNode).
			WithArguments(ctx, "controllers-failed-node").
			WithTimeout(2 * time.Second).
			Should(BeFalse())
	})
})

// allowed reports whether the user may delete the Incidents.
func allowed(ctx context.Context, g Gomega, user string) bool {
	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb:     "delete",
				Group:    incidentv1alpha1.GroupVersion.Group,
				Resource: "incidents",
			},
		},
	}
	g.Expect(env.Client.Create(ctx, review)).To(Succeed())

	return review.Status.Allowed
}

// The client of a controller, which has the token of its own ServiceAccount.
var _ = Describe("The client of a controller", func() {
	It("sends the requests of the controller with the token of its ServiceAccount", func(ctx SpecContext) {
		manager := serviceaccount.MakeUsername(sharedtypes.ReleaseNamespace, "controller-manager")
		controller := serviceaccount.MakeUsername(sharedtypes.ReleaseNamespace, app.ServiceAccountName("incident"))
		Expect(allowed(ctx, Default, manager)).To(BeFalse(), "the manager may not delete an Incident")
		Expect(allowed(ctx, Default, controller)).To(BeTrue(), "the incident controller may delete an Incident")

		startReplica("--controllers=incident", "--leader-elect=false")

		expectDeletedByTTL(ctx, "credentials-released-node")
	})
})
