package authn

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// audience is the audience of the authenticators of the specs.
const audience = "incident-service.test"

// WithClock sets the clock of the cache.
func WithClock(cacheClock clock.PassiveClock) AuthenticatorOption {
	return func(authenticator *Authenticator) {
		authenticator.clock = cacheClock
	}
}

// podToken creates a ServiceAccount, a Node and a pod on the Node, and returns the token of the pod for the audiences.
func podToken(ctx context.Context, audiences ...string) string {
	GinkgoHelper()

	name := "caller-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{
			NodeName:           name,
			ServiceAccountName: name,
			Containers:         []corev1.Container{{Name: "health-check", Image: "health-check"}},
		},
	}

	for _, object := range []client.Object{account, node, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences: audiences,
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}

	issued, err := env.Clientset.CoreV1().
		ServiceAccounts(account.Namespace).
		CreateToken(ctx, account.Name, tokenRequest, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return issued.Status.Token
}

// unreachableConfig returns the configuration of an address where no server listens.
func unreachableConfig(ctx context.Context) *rest.Config {
	GinkgoHelper()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	address := listener.Addr().String()
	Expect(listener.Close()).To(Succeed())

	return &rest.Config{
		Host:            "https://" + address,
		Timeout:         time.Second,
		TLSClientConfig: rest.TLSClientConfig{Insecure: true},
	}
}

// busyConfig returns the configuration of a server that answers each request with a 429 and a Retry-After of 30 s.
func busyConfig(context.Context) *rest.Config {
	busy := testenv.BusyServer()
	DeferCleanup(busy.Close)

	return &rest.Config{Host: busy.URL}
}

// concurrentCalls is the number of the concurrent calls of the specs of the shared reviews.
const concurrentCalls = 20

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

// The specs need a fake clock, or an API that does not answer or answers 429: the whole apiserver checks the verdicts.
var _ = Describe("The authenticator", func() {
	It("keeps the verdict of a token for 2 minutes, and the refusal of a token for 30 seconds: one TokenReview for "+
		"the requests of a caller in that time",
		func(ctx SpecContext) {
			token := podToken(ctx, audience)

			var reviews atomic.Int32

			fakeClock := testingclock.NewFakePassiveClock(time.Now())
			start := fakeClock.Now()
			reviewClient := kubernetes.NewForConfigOrDie(testenv.CountingConfig(env.Config, "tokenreviews", &reviews, nil))
			authenticator := NewAuthenticator(reviewClient, audience, WithClock(fakeClock))

			for range 3 {
				_, err := authenticator.Authenticate(ctx, token)
				Expect(err).NotTo(HaveOccurred())
			}

			Expect(reviews.Load()).To(BeEquivalentTo(1))

			for range 3 {
				_, err := authenticator.Authenticate(ctx, "not-a-token")
				Expect(err).To(beCode(codes.Unauthenticated, "token not authenticated"))
			}

			Expect(reviews.Load()).To(BeEquivalentTo(2), "one TokenReview for the refusals of a token")

			fakeClock.SetTime(start.Add(sharedtypes.AuthDeniedTTL + time.Second))

			_, err := authenticator.Authenticate(ctx, "not-a-token")
			Expect(err).To(beCode(codes.Unauthenticated, "token not authenticated"))
			Expect(reviews.Load()).To(BeEquivalentTo(3), "the refusal expired")

			_, err = authenticator.Authenticate(ctx, token)
			Expect(err).NotTo(HaveOccurred())
			Expect(reviews.Load()).To(BeEquivalentTo(3), "the verdict of the token did not expire")

			fakeClock.SetTime(start.Add(sharedtypes.AuthAllowedTTL + time.Second))

			_, err = authenticator.Authenticate(ctx, token)
			Expect(err).NotTo(HaveOccurred())
			Expect(reviews.Load()).To(BeEquivalentTo(4))
		})

	It("sends one TokenReview for the concurrent requests of a token that the cache does not have, and a request that "+
		"ends stops only its own wait",
		func(ctx SpecContext) {
			token := podToken(ctx, audience)

			var reviews atomic.Int32

			gate := make(chan struct{})
			countingConfig := testenv.CountingConfig(env.Config, "tokenreviews", &reviews, gate)
			authenticator := NewAuthenticator(kubernetes.NewForConfigOrDie(countingConfig), audience)

			var calls sync.WaitGroup

			for range concurrentCalls {
				calls.Go(func() {
					defer GinkgoRecover()

					identity, err := authenticator.Authenticate(ctx, token)
					Expect(err).NotTo(HaveOccurred())
					Expect(identity.PodUID).NotTo(BeEmpty())
				})
			}

			Eventually(reviews.Load).Should(BeEquivalentTo(1))
			Consistently(reviews.Load).
				WithTimeout(300 * time.Millisecond).
				Should(BeEquivalentTo(1))

			shortCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()

			_, err := authenticator.Authenticate(shortCtx, token)
			Expect(err).To(beCode(codes.DeadlineExceeded, "token validation deadline exceeded"))

			close(gate)
			calls.Wait()

			Expect(reviews.Load()).To(BeEquivalentTo(1))
		},
	)

	DescribeTable("answers Unavailable at once after one TokenReview, with the reason of an outage of the "+
		"authentication, when the TokenReview API",
		func(ctx SpecContext, outageConfig func(context.Context) *rest.Config) {
			var reviews atomic.Int32

			countingConfig := testenv.CountingConfig(outageConfig(ctx), "tokenreviews", &reviews, nil)
			authenticator := NewAuthenticator(kubernetes.NewForConfigOrDie(countingConfig), audience)

			call, cancel := context.WithTimeout(ctx, 10*time.Second)
			DeferCleanup(cancel)

			start := time.Now()
			_, err := authenticator.Authenticate(call, "a-token")
			Expect(err).To(beCode(codes.Unavailable, "token validation unavailable"))
			Expect(status.Convert(err).Details()).To(ContainElement(And(
				HaveField("Reason", AuthBackendUnavailableReason),
				HaveField("Domain", authErrorDomain),
			)))
			Expect(reviews.Load()).To(BeEquivalentTo(1), "the caller sends the call again, not the apiserver")
			Expect(time.Since(start)).To(BeNumerically("<", 2*time.Second))
		},
		Entry("does not answer", unreachableConfig),
		Entry("answers 429 with a Retry-After of 30 seconds", busyConfig),
	)
})
