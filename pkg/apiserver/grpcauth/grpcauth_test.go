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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
)

// audience is the audience of the validators of the specs.
const audience = "incident-service.test"

// podToken creates a ServiceAccount, a Node and a pod on the Node, and returns the token of the pod for the audiences.
func podToken(ctx context.Context, audiences ...string) (string, *corev1.Node, *corev1.ServiceAccount) {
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

	return request.Status.Token, node, account
}

// boundToken returns a token and the username of a new ServiceAccount: withPod binds a pod, scheduled gives it a Node.
func boundToken(ctx context.Context, withPod, scheduled bool, audiences ...string) (token, username string) {
	GinkgoHelper()

	name := "privileged-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	objects := []client.Object{account}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{ServiceAccountName: name,
			Containers: []corev1.Container{{Name: "monitor", Image: "monitor"}}}}
	if scheduled {
		pod.Spec.NodeName = name
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}

	if withPod {
		objects = append(objects, pod)
	}

	for _, object := range objects {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	spec := authenticationv1.TokenRequestSpec{Audiences: audiences}
	if withPod {
		spec.BoundObjectRef = &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
			UID: pod.UID}
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(account.Namespace).CreateToken(ctx, account.Name,
		&authenticationv1.TokenRequest{Spec: spec}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return request.Status.Token, "system:serviceaccount:default:" + name
}

// roundTripperFunc is an http.RoundTripper of a function.
type roundTripperFunc func(*http.Request) (*http.Response, error)

// RoundTrip calls f with the request.
func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// countingClientset returns a clientset of the API server of the suite that counts its TokenReviews.
func countingClientset(reviews *atomic.Int32) kubernetes.Interface {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
			if request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/tokenreviews") {
				reviews.Add(1)
			}

			return next.RoundTrip(request)
		})
	})

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset
}

// withToken returns the context of a received gRPC request with the authorization header.
func withToken(ctx context.Context, header string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(authorizationHeader, header))
}

// beCode succeeds for a gRPC error with the code, and with message in its message.
func beCode(code codes.Code, message string) OmegaMatcher {
	return And(
		WithTransform(status.Code, Equal(code)),
		WithTransform(func(err error) string { return status.Convert(err).Message() }, ContainSubstring(message)),
	)
}

var _ = Describe("The token validator", func() {
	It("authenticates the token of a pod: the user, its groups, the pod, and the node of the "+
		"pod", func(ctx SpecContext) {
		token, node, account := podToken(ctx, audience)

		validator, err := NewValidator(env.Clientset, audience)
		Expect(err).NotTo(HaveOccurred())

		identity, err := validator.Authenticate(ctx, token)
		Expect(err).NotTo(HaveOccurred())
		Expect(identity.Username).To(Equal("system:serviceaccount:default:" + account.Name))
		Expect(identity.UID).To(Equal(string(account.UID)))
		Expect(identity.Groups).To(ContainElements("system:serviceaccounts", "system:serviceaccounts:default"))
		Expect(identity.PodName).To(Equal(account.Name))
		Expect(identity.PodUID).NotTo(BeEmpty())
		Expect(identity.NodeName).To(Equal(node.Name))
		Expect(identity.NodeUID).To(Equal(string(node.UID)))
	})

	It("refuses a token for another audience, and a token that is not a token, with Unauthenticated",
		func(ctx SpecContext) {
			token, _, _ := podToken(ctx, "another-service")

			validator, err := NewValidator(env.Clientset, audience)
			Expect(err).NotTo(HaveOccurred())

			_, err = validator.Authenticate(ctx, token)
			Expect(err).To(beCode(codes.Unauthenticated, "token not authenticated"))

			_, err = validator.Authenticate(ctx, "not-a-token")
			Expect(err).To(beCode(codes.Unauthenticated, "token not authenticated"))
		})

	It("keeps the verdict of a token for 2 minutes: one TokenReview for the requests of a "+
		"caller", func(ctx SpecContext) {
		token, _, _ := podToken(ctx, audience)

		var reviews atomic.Int32

		clock := clocktesting.NewFakePassiveClock(time.Now())
		validator, err := NewValidator(countingClientset(&reviews), audience, WithClock(clock))
		Expect(err).NotTo(HaveOccurred())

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

		_, err = validator.Authenticate(ctx, token)
		Expect(err).NotTo(HaveOccurred())
		Expect(reviews.Load()).To(BeEquivalentTo(4))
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

		validator, err := NewValidator(down, audience, WithRetry(time.Second,
			wait.Backoff{Duration: 100 * time.Millisecond, Factor: 1, Steps: 5}))
		Expect(err).NotTo(HaveOccurred())

		_, err = validator.Authenticate(ctx, "a-token")
		Expect(err).To(beCode(codes.Unavailable, "token validation unavailable"))
		Expect(IsAuthBackendUnavailable(err)).To(BeTrue())
		Expect(IsAuthBackendUnavailable(status.Error(codes.Unavailable, "the server is gone"))).To(BeFalse())
	})

	It("answers Internal when the apiserver may not create TokenReviews: no retry helps", func(ctx SpecContext) {
		user, err := env.AddUser("no-tokenreviews-" + utilrand.String(6))
		Expect(err).NotTo(HaveOccurred())

		clientset, err := kubernetes.NewForConfig(user.Config())
		Expect(err).NotTo(HaveOccurred())

		validator, err := NewValidator(clientset, audience)
		Expect(err).NotTo(HaveOccurred())

		_, err = validator.Authenticate(ctx, "a-token")
		Expect(err).To(beCode(codes.Internal, "token validation failed"))
	})

	It("needs an audience", func() {
		_, err := NewValidator(env.Clientset, "")
		Expect(err).To(MatchError("an audience is necessary"))
	})
})

var _ = Describe("The bearer token of a request", func() {
	DescribeTable("comes from the metadata authorization",
		func(ctx context.Context, headers []string, token string, present bool, failure string) {
			if headers != nil {
				md := metadata.MD{}
				md.Append(authorizationHeader, headers...)
				ctx = metadata.NewIncomingContext(ctx, md)
			}

			got, ok, err := BearerTokenFromContext(ctx)
			if failure != "" {
				Expect(err).To(beCode(codes.Unauthenticated, failure))

				return
			}

			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(Equal(present))
			Expect(got).To(Equal(token))
		},
		Entry("no metadata", nil, "", false, ""),
		Entry("a bearer token", []string{"Bearer abc"}, "abc", true, ""),
		Entry("a scheme in any letter case", []string{"bEaReR abc"}, "abc", true, ""),
		Entry("another scheme", []string{"Basic abc"}, "", false, "must use the Bearer scheme"),
		Entry("no token", []string{"Bearer "}, "", false, "empty bearer token"),
		Entry("two headers", []string{"Bearer abc", "Bearer def"}, "", false, "multiple authorization headers"),
	)
})

var _ = Describe("The privileged service accounts", func() {
	It("are <namespace>:<name>, as the kube-apiserver can give them in a username", func() {
		usernames, err := PrivilegedUsernames([]string{"monitoring:switch-monitor", "kube-system:rack.monitor"})
		Expect(err).NotTo(HaveOccurred())
		Expect(usernames).To(HaveKey("system:serviceaccount:monitoring:switch-monitor"))
		Expect(usernames).To(HaveKey("system:serviceaccount:kube-system:rack.monitor"))

		for _, account := range []string{"switch-monitor", "a:b:c", "Monitoring:switch", "monitoring: switch",
			strings.Repeat("n", 64) + ":switch"} {
			_, err := PrivilegedUsernames([]string{account})
			Expect(err).To(HaveOccurred(), account)
		}
	})
})

var _ = Describe("The username of a service account", func() {
	It("is system:serviceaccount:<namespace>:<name> for the service account <namespace>:<name>", func() {
		Expect(ServiceAccountUsername("accelerator-health:incident-controller")).
			To(Equal("system:serviceaccount:accelerator-health:incident-controller"))
	})

	DescribeTable("is an error for a service account that is not <namespace>:<name> with good names",
		func(account, message string) {
			_, err := ServiceAccountUsername(account)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("no colon", "incident-controller",
			`the service account "incident-controller" must be <namespace>:<name>`),
		Entry("two colons", "accelerator-health:incident:controller",
			`the service account "accelerator-health:incident:controller" must be <namespace>:<name>`),
		Entry("a name that is not a DNS subdomain", "accelerator-health:Incident_Controller",
			"is not the username of a service account"),
	)
})

// report authenticates the token, authorizes the call with the metadata nodes, and returns the caller of the handler.
func report(ctx context.Context, token string, allowlist map[string]struct{}, nodes ...string) (*Caller, error) {
	GinkgoHelper()

	validator, err := NewValidator(env.Clientset, audience)
	Expect(err).NotTo(HaveOccurred())

	reply, err := NewUnaryServerInterceptor(validator, allowlist)(withToken(ctx, "Bearer "+token), "request",
		&grpc.UnaryServerInfo{FullMethod: reportMethod}, func(ctx context.Context, _ any) (any, error) {
			return authorize(ctx, nil, reportMethod, nodes...)
		})

	handled, _ := reply.(*Caller)

	return handled, err
}

var _ = Describe("A privileged caller", func() {
	It("reports for the node that it names in the metadata of each call, with the token of a scheduled pod",
		func(ctx SpecContext) {
			token, username := boundToken(ctx, true, true, audience)
			allowlist := map[string]struct{}{username: {}}

			for _, node := range []string{"node-a", "node-b"} {
				Expect(report(ctx, token, allowlist, node)).To(HaveField("Node", node))
			}
		})

	It("is refused with PermissionDenied with a token that is bound to no pod", func(ctx SpecContext) {
		token, username := boundToken(ctx, false, false, audience)

		Expect(report(ctx, token, map[string]struct{}{username: {}}, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "may name other nodes only with a pod-bound token"))
	})

	It("is refused with PermissionDenied with the token of a pod that has no node", func(ctx SpecContext) {
		token, username := boundToken(ctx, true, false, audience)

		Expect(report(ctx, token, map[string]struct{}{username: {}}, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "may name other nodes only with a token bound to a scheduled pod"))
	})
})

// The node of a node-local caller is the node name in its token. The check reads no Node.
var _ = Describe("A node-local caller", func() {
	It("reports for the node of the token of its pod, which it can also name in the metadata, and gets "+
		"PermissionDenied for another node", func(ctx SpecContext) {
		token, node, _ := podToken(ctx, audience)

		Expect(report(ctx, token, nil)).To(HaveField("Node", node.Name))
		Expect(report(ctx, token, nil, node.Name)).To(HaveField("Node", node.Name))
		Expect(report(ctx, token, nil, "node-b")).Error().To(beCode(codes.PermissionDenied,
			`may report only for the node "`+node.Name+`" of its token, not for "node-b"`))
	})

	It("is refused with PermissionDenied with a token that names no node: a token with no pod, and the token of a "+
		"pod that has no node", func(ctx SpecContext) {
		token, _ := boundToken(ctx, false, false, audience)

		Expect(report(ctx, token, nil, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "must present a pod-bound token"))

		token, _ = boundToken(ctx, true, false, audience)

		Expect(report(ctx, token, nil, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "must present a token bound to a scheduled pod"))
	})
})

var _ = Describe("The interceptor of the gRPC server", func() {
	handle := func(caller **Caller) grpc.UnaryHandler {
		return func(ctx context.Context, _ any) (any, error) {
			*caller = CallerFromContext(ctx)

			return "handled", nil
		}
	}

	It("puts the caller in the context of the handler: the user, its service account and groups, the node of its "+
		"pod, and its privilege", func(ctx SpecContext) {
		token, node, account := podToken(ctx, audience)

		validator, err := NewValidator(env.Clientset, audience)
		Expect(err).NotTo(HaveOccurred())

		for _, privileged := range []bool{false, true} {
			allowlist := map[string]struct{}{}
			if privileged {
				allowlist["system:serviceaccount:default:"+account.Name] = struct{}{}
			}

			var caller *Caller

			record := &grpcserver.CallRecord{}
			callCtx := grpcserver.ContextWithCallRecord(withToken(ctx, "Bearer "+token), record)

			reply, err := NewUnaryServerInterceptor(validator, allowlist)(callCtx, "request", &grpc.UnaryServerInfo{},
				handle(&caller))
			Expect(err).NotTo(HaveOccurred())
			Expect(reply).To(Equal("handled"))
			Expect(record.Caller).To(Equal("system:serviceaccount:default:" + account.Name))

			Expect(caller.Username).To(Equal("system:serviceaccount:default:" + account.Name))
			Expect(caller.Namespace).To(Equal(metav1.NamespaceDefault))
			Expect(caller.ServiceAccount).To(Equal(account.Name))
			Expect(caller.Groups).To(ContainElement("system:serviceaccounts:default"))
			Expect(caller.NodeName).To(Equal(node.Name))
			Expect(caller.NodeUID).To(Equal(string(node.UID)))
			Expect(caller.Privileged).To(Equal(privileged))
		}
	})

	It("refuses a request with no token, or with a token that the TokenReview refuses, and does not call the "+
		"handler", func(ctx SpecContext) {
		validator, err := NewValidator(env.Clientset, audience)
		Expect(err).NotTo(HaveOccurred())

		interceptor := NewUnaryServerInterceptor(validator, nil)

		var caller *Caller

		_, err = interceptor(ctx, "request", &grpc.UnaryServerInfo{}, handle(&caller))
		Expect(err).To(beCode(codes.Unauthenticated, "the request has no token"))

		_, err = interceptor(withToken(ctx, "Bearer not-a-token"), "request", &grpc.UnaryServerInfo{}, handle(&caller))
		Expect(err).To(beCode(codes.Unauthenticated, "token not authenticated"))
		Expect(caller).To(BeNil())
	})
})
