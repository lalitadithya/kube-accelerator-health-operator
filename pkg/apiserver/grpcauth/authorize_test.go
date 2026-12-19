package grpcauth

import (
	"context"
	"errors"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// reportMethod is the method of the interceptor in the specs.
const reportMethod = "/incident.IncidentServiceV1/Report"

// nodesOfRequest is the NodesOf of the specs: the request is the list of its nodes, or an error.
func nodesOfRequest(req any) ([]string, error) {
	if err, ok := req.(error); ok {
		return nil, err
	}

	nodes, _ := req.([]string)

	return nodes, nil
}

// newTestNode creates a Node with a new name, and deletes it after the spec.
func newTestNode(ctx context.Context) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + utilrand.String(6)}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed()) })

	return node
}

// nodeLocalCaller returns the caller of the token of a pod on node: not privileged, with the name and the UID of the
// node, as the authentication puts it in the context.
func nodeLocalCaller(node *corev1.Node) *Caller {
	return &Caller{
		Identity: Identity{Username: "system:serviceaccount:health:health-check", NodeName: node.Name,
			NodeUID: string(node.UID), PodName: "health-check", PodUID: "pod-uid"},
		Namespace: "health", ServiceAccount: "health-check",
	}
}

// privilegedCaller is a caller in the allowlist, with the token of a scheduled pod: it may report for each node.
var privilegedCaller = &Caller{Identity: Identity{Username: "system:serviceaccount:monitoring:switch-monitor",
	PodName: "switch-monitor", PodUID: "pod-uid", NodeName: "node-of-the-monitor", NodeUID: "node-uid"},
	Namespace: "monitoring", ServiceAccount: "switch-monitor", Privileged: true}

// getCounter returns a client of the suite that counts its reads.
func getCounter(gets *atomic.Int32) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
		key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		gets.Add(1)

		return c.Get(ctx, key, obj, opts...)
	}})
}

// startNodeInformer starts a metadata informer of the Nodes of the suite, as the apiserver runs it, and stops it
// after the spec. It returns its NodeUIDs.
func startNodeInformer(reader client.Reader) *NodeUIDs {
	GinkgoHelper()

	clientset, err := metadata.NewForConfig(env.Config)
	Expect(err).NotTo(HaveOccurred())

	factory := metadatainformer.NewSharedInformerFactory(clientset, 0)
	nodes := factory.ForResource(corev1.SchemeGroupVersion.WithResource("nodes"))
	informer := nodes.Informer()

	stop := make(chan struct{})
	factory.Start(stop)
	DeferCleanup(func() {
		close(stop)
		factory.Shutdown()
	})

	Expect(cache.WaitForCacheSync(stop, informer.HasSynced)).To(BeTrue())

	return NewNodeUIDs(nodes.Lister(), informer.HasSynced, reader)
}

// authorize runs the authorization interceptor of uids for the request of the caller, with a handler that counts its
// calls.
func authorize(ctx context.Context, uids *NodeUIDs, caller *Caller, method string, req any) (int, error) {
	if caller != nil {
		ctx = ContextWithCaller(ctx, caller)
	}

	calls := 0

	_, err := NewAuthorizationInterceptor(reportMethod, nodesOfRequest, uids)(ctx, req,
		&grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
			calls++

			return nil, nil
		})

	return calls, err
}

var _ = Describe("The authorization interceptor", func() {
	It("lets a node-local caller report for the node of its token, and reads the UID of the Node from the informer",
		func(ctx SpecContext) {
			node := newTestNode(ctx)

			var gets atomic.Int32

			uids := startNodeInformer(getCounter(&gets))
			Eventually(func() bool { _, ok := uids.cached(node.Name); return ok }).Should(BeTrue())

			Expect(authorize(ctx, uids, nodeLocalCaller(node), reportMethod, []string{node.Name})).To(Equal(1))
			Expect(gets.Load()).To(BeZero())
		})

	It("reads a Node that the informer does not have from the kube-apiserver: one GET", func(ctx SpecContext) {
		node := newTestNode(ctx)

		var gets atomic.Int32

		// An informer that never synced: the cache answers nothing.
		uids := NewNodeUIDs(nil, nil, getCounter(&gets))

		Expect(authorize(ctx, uids, nodeLocalCaller(node), reportMethod, []string{node.Name})).To(Equal(1))
		Expect(gets.Load()).To(BeEquivalentTo(1))
	})

	It("refuses a node-local caller that reports for another node with PermissionDenied, before the handler",
		func(ctx SpecContext) {
			own, other := newTestNode(ctx), newTestNode(ctx)
			uids := NewNodeUIDs(nil, nil, env.Client)

			calls, err := authorize(ctx, uids, nodeLocalCaller(own), reportMethod, []string{own.Name, other.Name})
			Expect(err).To(beCode(codes.PermissionDenied, `may report only for the node "`+own.Name+`"`))
			Expect(calls).To(BeZero())
		})

	It("refuses a node-local caller whose token has the name of the node but another UID, and a caller whose Node is "+
		"gone, with PermissionDenied", func(ctx SpecContext) {
		node := newTestNode(ctx)
		uids := startNodeInformer(env.Client)

		stale := node.DeepCopy()
		stale.UID = "uid-of-an-earlier-node"

		calls, err := authorize(ctx, uids, nodeLocalCaller(stale), reportMethod, []string{node.Name})
		Expect(err).To(beCode(codes.PermissionDenied, "but that Node has the UID "+string(node.UID)))
		Expect(calls).To(BeZero())

		// The informer gets the delete a moment later. Until then, its cache still has the Node.
		Expect(env.Client.Delete(ctx, node)).To(Succeed())
		Eventually(func() bool { _, ok := uids.cached(node.Name); return ok }).Should(BeFalse())

		calls, err = authorize(ctx, uids, nodeLocalCaller(node), reportMethod, []string{node.Name})
		Expect(err).To(beCode(codes.PermissionDenied, "does not exist"))
		Expect(calls).To(BeZero())
	})

	It("refuses a caller that is not privileged and has no node in its token, with PermissionDenied",
		func(ctx SpecContext) {
			node := newTestNode(ctx)
			unbound := &Caller{Identity: Identity{Username: "system:serviceaccount:tools:script"}, Namespace: "tools",
				ServiceAccount: "script"}

			calls, err := authorize(ctx, NewNodeUIDs(nil, nil, env.Client), unbound, reportMethod,
				[]string{node.Name})
			Expect(err).To(beCode(codes.PermissionDenied, "is not privileged, and its token names no node"))
			Expect(calls).To(BeZero())
		})

	It("lets a privileged caller report for each node, with no read", func(ctx SpecContext) {
		var gets atomic.Int32

		Expect(authorize(ctx, NewNodeUIDs(nil, nil, getCounter(&gets)), privilegedCaller, reportMethod,
			[]string{"node-a", "node-b"})).To(Equal(1))
		Expect(gets.Load()).To(BeZero())
	})

	It("refuses a request with no caller with Unauthenticated, and a batch with no valid node with InvalidArgument; "+
		"it lets another method through", func(ctx SpecContext) {
		uids := NewNodeUIDs(nil, nil, env.Client)

		_, err := authorize(ctx, uids, nil, reportMethod, []string{"node-a"})
		Expect(err).To(beCode(codes.Unauthenticated, "no authenticated caller"))

		_, err = authorize(ctx, uids, privilegedCaller, reportMethod, errors.New("incident 0: no node"))
		Expect(err).To(beCode(codes.InvalidArgument, "incident 0: no node"))

		Expect(authorize(ctx, uids, nil, "/incident.IncidentServiceV1/Other", []string{"node-a"})).To(Equal(1))
	})
})
