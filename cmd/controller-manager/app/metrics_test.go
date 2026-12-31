package app_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// accountToken returns a token of a new ServiceAccount in the namespace default, with the ClusterRole role if any.
func accountToken(ctx context.Context, role string) string {
	GinkgoHelper()

	account := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: "scraper-" + utilrand.String(6), Namespace: metav1.NamespaceDefault},
	}
	Expect(env.Client.Create(ctx, account)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, account))).To(Succeed())
	})

	if role != "" {
		binding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: account.Name},
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     role,
			},
			Subjects: []rbacv1.Subject{{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      account.Name,
				Namespace: account.Namespace,
			}},
		}
		Expect(env.Client.Create(ctx, binding)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
		})
	}

	tokenRequest, err := env.Clientset.CoreV1().
		ServiceAccounts(account.Namespace).
		CreateToken(ctx, account.Name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return tokenRequest.Status.Token
}

// scrapeStatus gets /metrics of the replica over HTTPS with the token, and returns only its status code, or 0.
func (r *replica) scrapeStatus(ctx context.Context, token string) int {
	GinkgoHelper()

	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		fmt.Sprintf("https://127.0.0.1:%d/metrics", r.metricsPort),
		nil,
	)
	Expect(err).NotTo(HaveOccurred())

	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	response, err := httpClient.Do(request)
	if err != nil {
		return 0
	}
	defer response.Body.Close()

	return response.StatusCode
}

// The secure metrics endpoint of a controller, which needs a token with the right to get /metrics.
var _ = Describe("The metrics of a controller", func() {
	It("need a token with the right to get /metrics, which the ClusterRole metrics-reader of the chart gives",
		func(ctx SpecContext) {
			controllerManager := startReplica("--controllers=incident", "--leader-elect=false", "--metrics-secure=true")

			Eventually(controllerManager.scrapeStatus).
				WithArguments(ctx, "").
				Should(Equal(http.StatusUnauthorized))

			Expect(controllerManager.scrapeStatus(ctx, accountToken(ctx, ""))).To(Equal(http.StatusForbidden))

			token := accountToken(ctx, sharedtypes.ReleaseNamespace+"-metrics-reader")

			Eventually(controllerManager.scrapeStatus).
				WithArguments(ctx, token).
				Should(Equal(http.StatusOK))
		})
})
