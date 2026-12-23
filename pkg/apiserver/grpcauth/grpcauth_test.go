package grpcauth

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// audience is the audience of the validators of the specs.
const audience = "incident-service.test"

// WithRetry sets the retry window and the backoff of a TokenReview.
func WithRetry(window time.Duration, backoff wait.Backoff) ValidatorOption {
	return func(v *Validator) {
		v.retryWindow, v.backoff = window, backoff
	}
}

// WithClock sets the clock of the cache.
func WithClock(c clock.PassiveClock) ValidatorOption {
	return func(v *Validator) {
		v.clock = c
	}
}

// podToken creates a ServiceAccount, a Node and a pod on the Node, and returns the token of the pod for the audiences.
func podToken(ctx context.Context, audiences ...string) string {
	GinkgoHelper()

	name := "caller-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{NodeName: name, ServiceAccountName: name,
			Containers: []corev1.Container{{Name: "health-check", Image: "health-check"}}}}

	for _, object := range []client.Object{account, node, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(account.Namespace).CreateToken(ctx, account.Name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: audiences,
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
				UID: pod.UID}}}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return request.Status.Token
}

// allowSelfAll returns a new namespace where a Role lets the user report on incidents/self-all, when envtest allows it.
func allowSelfAll(ctx context.Context, user string) string {
	GinkgoHelper()

	namespace := "release-" + utilrand.String(6)
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "reporter", Namespace: namespace},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{v1alpha1.GroupVersion.Group},
			Resources: []string{incidentsResource + "/" + string(SubresourceSelfAll)}, Verbs: []string{reportVerb}}}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "reporter", Namespace: namespace},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: user}}}

	for _, object := range []client.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, role,
		binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
	}

	Eventually(ctx, func(g Gomega) bool {
		allowed, err := NewAccessReviewer(env.Clientset, namespace, nil).allowed(ctx, &Identity{Username: user},
			SubresourceSelfAll)
		g.Expect(err).NotTo(HaveOccurred())

		return allowed
	}).Should(BeTrue())

	return namespace
}

// roundTripperFunc is an http.RoundTripper of a function.
type roundTripperFunc func(*http.Request) (*http.Response, error)

// RoundTrip calls f with the request.
func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// countingClientset returns a clientset of the API server of the suite that counts its creates of the resource.
func countingClientset(reviews *atomic.Int32, resource string) kubernetes.Interface {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
			if request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/"+resource) {
				reviews.Add(1)
			}

			return next.RoundTrip(request)
		})
	})

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset
}

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// The specs need a fake clock, or an API that does not answer: the whole apiserver checks the verdicts.
var _ = Describe("The token validator and the access reviewer", func() {
	It("keeps the verdict of a token for 2 minutes: one TokenReview for the requests of a "+
		"caller", func(ctx SpecContext) {
		token := podToken(ctx, audience)

		var reviews atomic.Int32

		clock := clocktesting.NewFakePassiveClock(time.Now())
		validator := NewValidator(countingClientset(&reviews, "tokenreviews"), audience, WithClock(clock))

		for range 3 {
			_, err := validator.Authenticate(ctx, token)
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(reviews.Load()).To(BeEquivalentTo(1))

		for range 2 {
			_, err := validator.Authenticate(ctx, "not-a-token")
			Expect(err).To(HaveOccurred())
		}

		Expect(reviews.Load()).To(BeEquivalentTo(3))

		clock.SetTime(clock.Now().Add(cacheTTL + time.Second))

		_, err := validator.Authenticate(ctx, token)
		Expect(err).NotTo(HaveOccurred())
		Expect(reviews.Load()).To(BeEquivalentTo(4))
	})

	It("keeps an allowed answer of a SubjectAccessReview for 2 minutes, and a denied answer for 30 seconds: one "+
		"review for the calls of a user and a subresource in that time", func(ctx SpecContext) {
		namespace := allowSelfAll(ctx, "reporter")

		var reviews atomic.Int32

		clock := clocktesting.NewFakePassiveClock(time.Now())
		start := clock.Now()
		reviewer := NewAccessReviewer(countingClientset(&reviews, "subjectaccessreviews"), namespace, clock)
		reporter := &Identity{Username: "reporter", Groups: []string{"system:authenticated"}}
		stranger := &Identity{Username: "stranger", Groups: []string{"system:authenticated"}}

		for range 3 {
			Expect(reviewer.allowed(ctx, reporter, SubresourceSelfAll)).To(BeTrue())
			Expect(reviewer.allowed(ctx, stranger, SubresourceSelfAll)).To(BeFalse())
		}

		Expect(reviews.Load()).To(BeEquivalentTo(2))

		clock.SetTime(start.Add(deniedAnswerTTL + time.Second))

		Expect(reviewer.allowed(ctx, reporter, SubresourceSelfAll)).To(BeTrue())
		Expect(reviewer.allowed(ctx, stranger, SubresourceSelfAll)).To(BeFalse())
		Expect(reviews.Load()).To(BeEquivalentTo(3), "only the denied answer expired")

		clock.SetTime(start.Add(allowedAnswerTTL + time.Second))

		Expect(reviewer.allowed(ctx, reporter, SubresourceSelfAll)).To(BeTrue())
		Expect(reviews.Load()).To(BeEquivalentTo(4), "the allowed answer expired")
	})

	It("answers Unavailable, with the reason of an outage of the authentication, when the TokenReview API does not "+
		"answer", func(ctx SpecContext) {
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		address := listener.Addr().String()
		Expect(listener.Close()).To(Succeed())

		down, err := kubernetes.NewForConfig(&rest.Config{Host: "https://" + address, Timeout: time.Second,
			TLSClientConfig: rest.TLSClientConfig{Insecure: true}})
		Expect(err).NotTo(HaveOccurred())

		validator := NewValidator(down, audience, WithRetry(time.Second,
			wait.Backoff{Duration: 100 * time.Millisecond, Factor: 1, Steps: 5}))

		_, err = validator.Authenticate(ctx, "a-token")
		Expect(err).To(beCode(codes.Unavailable, "token validation unavailable"))
		Expect(status.Convert(err).Details()).To(ContainElement(And(
			HaveField("Reason", AuthBackendUnavailableReason), HaveField("Domain", authErrorDomain))))
	})
})
