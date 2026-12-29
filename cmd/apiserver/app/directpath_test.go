package app_test

import (
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/controller-manager/pkg/clientbuilder"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// controllerConfig returns the client configuration of the controller with the ServiceAccount account, as the
// controller-manager makes it in the database mode: kube-apiserver, the token of the account, and the route to
// testServer.
func controllerConfig(testServer *apiservertesting.TestServer, account string) *rest.Config {
	GinkgoHelper()

	builder := clientbuilder.NewDynamicClientBuilder(
		rest.AnonymousClientConfig(env.Config),
		env.Clientset.CoreV1(),
		metav1.NamespaceDefault,
	)

	config, err := builder.Config(account)
	Expect(err).NotTo(HaveOccurred())

	caFile := filepath.Join(GinkgoT().TempDir(), "ca.crt")
	Expect(os.WriteFile(caFile, testServer.CA, 0o600)).To(Succeed())

	route, err := kubeclient.NewAPIGroupRoute(testServer.URL, caFile)
	Expect(err).NotTo(HaveOccurred())
	route.Apply(config)

	return config
}

var _ = Describe("The direct path of the controllers in the database mode", func() {
	It("sends a request of the API of the Incidents straight to the apiserver with the token of the controller, and a "+
		"request of another group to kube-apiserver",
		func(ctx SpecContext) {
			createIncident(ctx, apiServerClient(incidentsAdmin), "direct-path")

			account := "direct-path-controller"
			user := serviceaccount.MakeUsername(metav1.NamespaceDefault, account)
			allowUser(ctx, user, authorizationv1.ResourceAttributes{
				Group:    incidentv1alpha1.APIGroupName,
				Resource: "incidents",
				Verb:     "get",
			})

			config := controllerConfig(incidentsServer, account)

			incident := &incidentv1alpha1.Incident{}
			Expect(groupClient(config).Get().Resource("incidents").Name("direct-path").Do(ctx).Into(incident)).To(
				Succeed(),
				"kube-apiserver of envtest does not serve the group: only the apiserver answers",
			)
			Expect(incident.Name).To(Equal("direct-path"))

			review, err := kubernetes.NewForConfigOrDie(config).
				AuthenticationV1().
				SelfSubjectReviews().
				Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred(), "the apiserver does not serve the group of the review")
			Expect(review.Status.UserInfo.Username).To(Equal(user))
		})
})
