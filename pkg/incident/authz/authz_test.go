package authz

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// concurrentCalls is the number of the concurrent calls of the spec of the shared reviews.
const concurrentCalls = 20

// allowSelfAll returns a new namespace where a Role lets the user report on incidents/self-all, when envtest allows it.
func allowSelfAll(ctx context.Context, user string) string {
	GinkgoHelper()

	namespace := "release-" + utilrand.String(6)
	releaseNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "reporter", Namespace: namespace},
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
				Resources: []string{sharedtypes.IncidentsResource + "/" + string(sharedtypes.SubresourceSelfAll)},
				Verbs:     []string{sharedtypes.ReportVerb},
			},
		},
	}
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "reporter", Namespace: namespace},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     role.Name,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:     rbacv1.UserKind,
				APIGroup: rbacv1.GroupName,
				Name:     user,
			},
		},
	}

	for _, object := range []client.Object{releaseNamespace, role, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
	}

	Eventually(ctx, func(g Gomega) bool {
		authorizer := NewAuthorizer(env.Clientset, namespace, nil)
		allowed, err := authorizer.allowed(ctx, &authn.Identity{Username: user}, sharedtypes.SubresourceSelfAll)
		g.Expect(err).NotTo(HaveOccurred())

		return allowed
	}).Should(BeTrue())

	return namespace
}

// The specs need a fake clock, or an API that answers 429: the whole apiserver checks the answers.
var _ = Describe("The authorizer", func() {
	It("keeps an allowed answer of a SubjectAccessReview for 2 minutes, and a denied answer for 30 seconds: one "+
		"review for the calls of a user and a subresource in that time",
		func(ctx SpecContext) {
			namespace := allowSelfAll(ctx, "reporter")

			var reviews atomic.Int32

			fakeClock := testingclock.NewFakePassiveClock(time.Now())
			start := fakeClock.Now()
			countingConfig := testenv.CountingConfig(env.Config, "subjectaccessreviews", &reviews, nil)
			reviewClient := kubernetes.NewForConfigOrDie(countingConfig)
			authorizer := NewAuthorizer(reviewClient, namespace, fakeClock)
			agent := &authn.Identity{Username: "reporter", Groups: []string{"system:authenticated"}}
			stranger := &authn.Identity{Username: "stranger", Groups: []string{"system:authenticated"}}

			for range 3 {
				Expect(authorizer.allowed(ctx, agent, sharedtypes.SubresourceSelfAll)).To(BeTrue())
				Expect(authorizer.allowed(ctx, stranger, sharedtypes.SubresourceSelfAll)).To(BeFalse())
			}

			Expect(reviews.Load()).To(BeEquivalentTo(2))

			fakeClock.SetTime(start.Add(sharedtypes.AuthDeniedTTL + time.Second))

			Expect(authorizer.allowed(ctx, agent, sharedtypes.SubresourceSelfAll)).To(BeTrue())
			Expect(authorizer.allowed(ctx, stranger, sharedtypes.SubresourceSelfAll)).To(BeFalse())
			Expect(reviews.Load()).To(BeEquivalentTo(3), "only the denied answer expired")

			fakeClock.SetTime(start.Add(sharedtypes.AuthAllowedTTL + time.Second))

			Expect(authorizer.allowed(ctx, agent, sharedtypes.SubresourceSelfAll)).To(BeTrue())
			Expect(reviews.Load()).To(BeEquivalentTo(4), "the allowed answer expired")
		})

	It("sends one SubjectAccessReview for the concurrent calls of a user and a subresource that the cache does not have",
		func(ctx SpecContext) {
			namespace := allowSelfAll(ctx, "reporter")

			var reviews atomic.Int32

			gate := make(chan struct{})
			countingConfig := testenv.CountingConfig(env.Config, "subjectaccessreviews", &reviews, gate)
			authorizer := NewAuthorizer(kubernetes.NewForConfigOrDie(countingConfig), namespace, nil)
			agent := &authn.Identity{Username: "reporter", Groups: []string{"system:authenticated"}}

			var calls sync.WaitGroup

			for subresource, expected := range map[sharedtypes.Subresource]bool{
				sharedtypes.SubresourceSelfAll:  true,
				sharedtypes.SubresourceSelfInfo: false,
			} {
				for range concurrentCalls / 2 {
					calls.Go(func() {
						defer GinkgoRecover()

						Expect(authorizer.allowed(ctx, agent, subresource)).To(Equal(expected), "%s", subresource)
					})
				}
			}

			Eventually(reviews.Load).Should(BeEquivalentTo(2))
			Consistently(reviews.Load).
				WithTimeout(300 * time.Millisecond).
				Should(BeEquivalentTo(2))

			close(gate)
			calls.Wait()

			Expect(reviews.Load()).To(BeEquivalentTo(2), "one review for each subresource")
		},
	)

	It("answers Unavailable at once after one SubjectAccessReview, with the reason of an outage of the authorization, "+
		"when the SubjectAccessReview API answers 429 with a Retry-After of 30 seconds",
		func(ctx SpecContext) {
			busy := testenv.BusyServer()
			DeferCleanup(busy.Close)

			var reviews atomic.Int32

			busyConfig := &rest.Config{Host: busy.URL}
			countingConfig := testenv.CountingConfig(busyConfig, "subjectaccessreviews", &reviews, nil)
			authorizer := NewAuthorizer(kubernetes.NewForConfigOrDie(countingConfig), "release", nil)
			agent := &authn.Identity{Username: "reporter", Groups: []string{"system:authenticated"}}

			call, cancel := context.WithTimeout(ctx, 10*time.Second)
			DeferCleanup(cancel)

			start := time.Now()
			_, err := authorizer.allowed(call, agent, sharedtypes.SubresourceSelfAll)
			Expect(status.Code(err)).To(Equal(codes.Unavailable), "%v", err)
			Expect(status.Convert(err).Message()).To(ContainSubstring("the authorization is unavailable"))
			Expect(status.Convert(err).Details()).To(ContainElement(
				HaveField("Reason", authn.AuthBackendUnavailableReason),
			))
			Expect(reviews.Load()).To(BeEquivalentTo(1), "the caller sends the call again, not the apiserver")
			Expect(time.Since(start)).To(BeNumerically("<", 2*time.Second))
		})
})
