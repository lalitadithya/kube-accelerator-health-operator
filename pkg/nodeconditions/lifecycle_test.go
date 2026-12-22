package nodeconditions

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ttl"
)

var _ = Describe("The deletion of the Incident", func() {
	It("removes the conditions of the controller from the Node, also of an open failure, and then removes its "+
		"finalizer", func(ctx SpecContext) {
		name := uniqueName("undo")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		incident := getIncident(ctx, name)
		incident.Finalizers = append(incident.Finalizers, "example.com/hold")
		Expect(env.Client.Update(ctx, incident)).To(Succeed())
		r := newReconciler(cached, newClock())
		applied(ctx, r, name)
		Expect(typesOf(ctx, name)).To(HaveLen(2))

		deleteIncident(ctx, name)
		removal(ctx, r, name)

		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
		Expect(ownsConditions(getNode(ctx, name))).To(BeFalse(),
			"the field manager of the controller owns no field of the Node")
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer),
			"the finalizer goes in the next pass")

		pass(ctx, r, name)

		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf("example.com/hold"),
			"the finalizer of another owner stays")
	})

	It("removes the finalizer at once when the Node is gone, and sends no request to the Node", func(ctx SpecContext) {
		name := uniqueName("node-gone")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		applied(ctx, r, name)

		deleteNode(ctx, name)
		deleteIncident(ctx, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
	})

	It("applies the conditions to a new Node with the name, and removes them at the deletion of the Incident",
		func(ctx SpecContext) {
			name := uniqueName("node-replaced")
			earlier := createNode(ctx, name)
			createIncident(ctx, name, earlier.UID, nodeFailure(name))
			var counted writes
			r := newReconciler(countWrites(cached, &counted), newClock())
			applied(ctx, r, name)

			deleteNode(ctx, name)
			createNode(ctx, name)
			pass(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady, corev1.NodeConditionType("NodeFailed")))

			deleteIncident(ctx, name)
			removal(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
			pass(ctx, r, name)

			Expect(gone(ctx, name)).To(BeTrue())
			Expect(counted.nodes.Load()).To(BeEquivalentTo(3))
		})

	It("keeps the finalizer while the cache lags the first write to the Node", func(ctx SpecContext) {
		name := uniqueName("lagging")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())
		pass(ctx, r, name)
		lagging := frozenCache(ctx, name)
		pass(ctx, r, name)
		deleteIncident(ctx, name)
		synced(ctx, informers, name)

		_, err := newReconciler(clientOf(splitReader{incidents: informers, nodes: lagging}), newClock()).Reconcile(ctx,
			requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
		Expect(typesOf(ctx, name)).To(ContainElement(corev1.NodeConditionType("NodeFailed")))

		removal(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})

	It("removes its finalizer when another field manager also owns a condition of the Incident", func(ctx SpecContext) {
		name := uniqueName("co-owned")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())
		applied(ctx, r, name)

		condition := conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		Expect(env.Client.Status().Apply(ctx, corev1ac.Node(name).WithStatus(corev1ac.NodeStatus().WithConditions(
			corev1ac.NodeCondition().WithType(condition.Type).WithStatus(condition.Status).
				WithReason(condition.Reason).WithMessage(condition.Message))), client.FieldOwner("someone"))).
			To(Succeed())

		deleteIncident(ctx, name)
		removal(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(ownsConditions(getNode(ctx, name))).To(BeFalse())
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Reason", ReasonFailureOpen),
			"the condition of the other writer stays")
	})
})

var _ = Describe("The preconditions of a pass", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeNotFound
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_EmptyHealthEvents
	It("skips an Incident whose Node does not exist, and writes nothing", func(ctx SpecContext) {
		name := uniqueName("no-node")
		createIncident(ctx, name, goneNodeUID, nodeFailure(name))
		var counted writes

		pass(ctx, newReconciler(countWrites(cached, &counted), newClock()), name)

		Expect(counted.nodes.Load() + counted.incidents.Load()).To(BeZero())
		Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
	})

	It("applies, changes and removes the conditions of an Incident whose response is paused", func(ctx SpecContext) {
		name := uniqueName("paused")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		pause(ctx, name)
		r := newReconciler(cached, newClock())

		applied(ctx, r, name)
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status", corev1.ConditionTrue))

		setFailures(ctx, name, resolved(nodeFailure(name)))
		pass(ctx, r, name)
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status", corev1.ConditionFalse))

		deleteIncident(ctx, name)
		removal(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})

	It("removes the finalizer of a live Incident with no failure, after the removal of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("no-failure")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			r := newReconciler(cached, newClock())
			applied(ctx, r, name)

			setFailures(ctx, name)
			removal(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})
})

var _ = Describe("The watch of the Nodes", func() {
	nodeOf := func(name, uid string, conditions []corev1.NodeCondition) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
			Status: corev1.NodeStatus{Conditions: conditions}}
	}
	ready := corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
		LastHeartbeatTime: metav1.NewTime(start)}
	failed := corev1.NodeCondition{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen,
		Message: "Node node-1: DeviceFellOffBus", LastHeartbeatTime: metav1.NewTime(start)}

	DescribeTable("queues the Incidents of the Node by the index of nodeMeta, only when a pass can change something",
		func(ctx SpecContext, send func(ctx context.Context, r *Reconciler, node string, q requestQueue), want bool) {
			name := uniqueName("watched")
			createIncident(ctx, name, "uid-1", nodeFailure(name))
			synced(ctx, informers, name)
			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(q.ShutDown)

			send(ctx, newReconciler(cached, newClock()), name, q)

			if !want {
				Expect(q.Len()).To(BeZero())

				return
			}

			Expect(q.Len()).To(Equal(1))

			request, _ := q.Get()
			Expect(request).To(Equal(requestOf(name)))
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/the Node is created again
		Entry("the Node is created again with the same name",
			func(ctx context.Context, r *Reconciler, node string, q requestQueue) {
				r.queueChangedNode(ctx, event.UpdateEvent{
					ObjectOld: nodeOf(node, "uid-1", []corev1.NodeCondition{ready, failed}),
					ObjectNew: nodeOf(node, "uid-2", []corev1.NodeCondition{ready})}, q)
			}, true),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
		Entry("a heartbeat of the kubelet", func(ctx context.Context, r *Reconciler, node string, q requestQueue) {
			beat := ready
			beat.LastHeartbeatTime = metav1.NewTime(start.Add(time.Minute))
			r.queueChangedNode(ctx, event.UpdateEvent{
				ObjectOld: nodeOf(node, "uid-1", []corev1.NodeCondition{ready, failed}),
				ObjectNew: nodeOf(node, "uid-1", []corev1.NodeCondition{beat, failed})}, q)
		}, false),
	)
})

var _ = Describe("The node condition controller in a manager", func() {
	It("applies, repairs and removes the conditions with the rules of the chart", func(ctx SpecContext) {
		name := uniqueName("manager")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))

		startManager(ctx, configWithChartRules(ctx))

		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))

		Expect(env.Client.Status().Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.StrategicMergePatchType,
				[]byte(`{"status":{"conditions":[{"type":"NodeFailed","$patch":"delete"}]}}`)),
			client.FieldOwner("someone"))).To(Succeed())
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))

		setFailures(ctx, name, resolved(nodeFailure(name)))
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionFalse))

		deleteIncident(ctx, name)
		Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})
})

var _ = Describe("The node condition controller with the TTL controller", func() {
	It("lets the TTL controller delete the Incident of a deleted Node and of a released node", func(ctx SpecContext) {
		deleted, released := uniqueName("ttl-deleted"), uniqueName("ttl-released")
		for _, name := range []string{deleted, released} {
			createIncident(ctx, name, createNode(ctx, name).UID, nodeFailure(name))
		}

		startManager(ctx, env.Config)
		startTTLManager(ctx)

		for _, name := range []string{deleted, released} {
			Eventually(func() *corev1.NodeCondition {
				return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
			}).ShouldNot(BeNil())
		}

		deleteNode(ctx, deleted)
		Eventually(func() bool { return gone(ctx, deleted) }).Should(BeTrue())

		setFailures(ctx, released, resolved(nodeFailure(released)))
		incident := getIncident(ctx, released)
		_, err := stage.Record(ctx, env.Client, incident, "quarantine", &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, "set by the spec"))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() bool { return gone(ctx, released) }).Should(BeTrue())
		Expect(typesOf(ctx, released)).To(ConsistOf(corev1.NodeReady))
	})
})

// splitReader reads the Incidents with incidents, and the Nodes with nodes.
type splitReader struct {
	// incidents reads the Incidents.
	incidents client.Reader
	// nodes reads the Nodes.
	nodes client.Reader
}

// Get reads a Node with nodes, and any other object with incidents.
func (r splitReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok {
		return r.nodes.Get(ctx, key, obj, opts...)
	}

	return r.incidents.Get(ctx, key, obj, opts...)
}

// List lists the objects with incidents.
func (r splitReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return r.incidents.List(ctx, list, opts...)
}

// chartRules are the rules of the ClusterRole of the controller in the chart, which needs no other rule.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "patch"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch"}},
	{APIGroups: []string{""}, Resources: []string{"nodes/status"}, Verbs: []string{"patch"}},
}

// configWithChartRules returns a config of a user with only chartRules, after the authorizer allows the rules.
func configWithChartRules(ctx context.Context) *rest.Config {
	GinkgoHelper()

	user := uniqueName("nodeconditions")
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: user}, Rules: chartRules}
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: user},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: user},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}

	for _, obj := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		})
	}

	Eventually(func(g Gomega) {
		review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User: user, ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb: "patch", Resource: "nodes", Subresource: "status",
			},
		}}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}).Should(Succeed())

	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}

	return cfg
}

// startManager runs the controller with the clients of cfg and a shared cache, as the controller-manager does.
func startManager(ctx context.Context, cfg *rest.Config) {
	GinkgoHelper()

	mgr := newManager(ctx)

	c, err := client.New(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: mgr.GetCache()}})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper()})
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(c, live, clock.RealClock{}).SetupWithManager(mgr)).To(Succeed())

	run(mgr)
}

// startTTLManager runs the TTL controller in a manager of its own, as its pod does, and stops it after the spec.
func startTTLManager(ctx context.Context) {
	GinkgoHelper()

	mgr := newManager(ctx)
	Expect(ttl.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), 24*time.Hour, clock.RealClock{}).
		SetupWithManager(mgr)).To(Succeed())

	run(mgr)
}

// newManager returns a manager with the shared cache of the controller-manager: its options and its indexes.
func newManager(ctx context.Context) ctrl.Manager {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	return mgr
}

// run starts mgr, and stops it after the spec.
func run(mgr ctrl.Manager) {
	GinkgoHelper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})
}
