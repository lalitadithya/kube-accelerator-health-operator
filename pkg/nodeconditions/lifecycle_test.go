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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ttl"
)

var _ = Describe("The deletion of the Incident", func() {
	// The TTL controller deletes a resolved and released Incident, and each Incident at the TTL, whatever its status.
	// The deletion removes the conditions in each case, also an open one.
	DescribeTable("removes the conditions of the controller from the Node, and then removes its finalizer",
		func(ctx SpecContext, entries func(string) []v1alpha1.IncidentEntry) {
			name := uniqueName("undo")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, entries(name)...)
			incident := getIncident(ctx, name)
			incident.Finalizers = append(incident.Finalizers, v1alpha1.QuarantineFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
			r := newReconciler(cached, newClock())
			applied(ctx, r, name)
			Expect(typesOf(ctx, name)).To(HaveLen(1 + len(entries(name))))

			deleteIncident(ctx, name)
			pass(ctx, r, name)

			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
			Expect(ownsConditions(getNode(ctx, name))).To(BeFalse(),
				"the field manager of the controller owns no field of the Node")
			Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer),
				"the finalizer goes in the next pass")

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).Finalizers).To(ConsistOf(v1alpha1.QuarantineFinalizer),
				"the finalizer of the quarantine stage stays")
		},
		Entry("an open failure, at the TTL", func(name string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{nodeFailure(name)}
		}),
		Entry("resolved failures of two types, after the release", func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedEntry(v1alpha1.IncidentTypeNodeFailed),
				resolvedEntry(v1alpha1.IncidentTypeDeviceFailed)}
		}),
	)

	// Rule 1 of the TTL controller. The conditions went with the Node.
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

	// Rule 2 of the TTL controller. Only the TTL controller compares the UID of the Node with the Incident. Thus a new
	// Node with the name gets the conditions of the Incident until the deletion, and the deletion removes them.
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
			pass(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
			pass(ctx, r, name)

			Expect(gone(ctx, name)).To(BeTrue())
			Expect(counted.nodes.Load()).To(BeEquivalentTo(3))
		})

	// The cache can lag the first write to the Node. A read from the API server confirms that the Node has no condition
	// of the controller before the finalizer goes. Else the conditions would stay on the Node with no Incident.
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
			stage.IncidentRequest(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
		Expect(typesOf(ctx, name)).To(ContainElement(corev1.NodeConditionType("NodeFailed")))

		pass(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})

	// A condition with a type of the controller can have another owner too, such as another writer that applies the
	// same values. The apply removes only what the controller owns. The finalizer must still go.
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
		pass(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(ownsConditions(getNode(ctx, name))).To(BeFalse())
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Reason", ReasonFailureOpen),
			"the condition of the other writer stays")
	})
})

var _ = Describe("The preconditions of a pass", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeNotFound
	// NVSentinel returns the error of the write. The incident service writes no Incident for a Node that does not exist,
	// and the watch queues the Incident of a new Node.
	It("skips an Incident whose Node does not exist, and writes nothing", func(ctx SpecContext) {
		name := uniqueName("no-node")
		createIncident(ctx, name, "", nodeFailure(name))
		var counted writes

		pass(ctx, newReconciler(countWrites(cached, &counted), newClock()), name)

		Expect(counted.nodes.Load() + counted.incidents.Load()).To(BeZero())
		Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
	})

	// Only the TTL controller compares the UID of the Node with the Incident. It then deletes the Incident.
	It("applies the conditions of an Incident of an earlier Node to the Node with the name", func(ctx SpecContext) {
		name := uniqueName("earlier")
		earlier := createNode(ctx, name)
		deleteNode(ctx, name)
		createNode(ctx, name)
		createIncident(ctx, name, earlier.UID, nodeFailure(name))

		applied(ctx, newReconciler(cached, newClock()), name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).NotTo(BeNil())
	})

	// An Incident that another writer created has no UID: the controller cannot tell, and applies.
	It("applies the conditions of an Incident with no node UID", func(ctx SpecContext) {
		name := uniqueName("no-uid")
		createNode(ctx, name)
		createIncident(ctx, name, "", nodeFailure(name))

		applied(ctx, newReconciler(cached, newClock()), name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).NotTo(BeNil())
	})

	// With no failure and no condition on the Node, the Incident needs no finalizer.
	It("removes the finalizer of a live Incident with no failure, after the removal of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("no-failure")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			r := newReconciler(cached, newClock())
			applied(ctx, r, name)

			setFailures(ctx, name)
			pass(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_EmptyHealthEvents
	It("ends the pass with no error for an Incident that is gone", func(ctx SpecContext) {
		result, err := newReconciler(cached, newClock()).Reconcile(ctx, stage.IncidentRequest(uniqueName("gone")))
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
	})
})

var _ = Describe("The cache and the watch of the Nodes", func() {
	It("keeps only the name, the UID, the conditions and the managed fields of the controller", func() {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "node-1", UID: "uid-1", ResourceVersion: "7",
				Labels:      map[string]string{"label": "value"},
				Annotations: map[string]string{"annotation": "value"},
				ManagedFields: []metav1.ManagedFieldsEntry{
					{Manager: kubeletManager, Operation: metav1.ManagedFieldsOperationUpdate, Subresource: "status"},
					{Manager: Name, Operation: metav1.ManagedFieldsOperationApply, Subresource: "status",
						APIVersion: "v1", FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:status":{}}`)}},
				},
			},
			Spec: corev1.NodeSpec{Unschedulable: true, Taints: []corev1.Taint{{Key: "taint", Effect: "NoSchedule"}}},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen},
				},
				Images: []corev1.ContainerImage{{Names: []string{"image"}, SizeBytes: 1}},
			},
		}

		kept, err := TransformNode(node)
		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: "uid-1", ResourceVersion: "7",
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: Name, Operation: metav1.ManagedFieldsOperationApply,
					Subresource: "status", APIVersion: "v1"}}},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
				{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen},
			}},
		}))
	})

	// The transform keeps no managed fields of another object, such as the metadata of a Node.
	It("removes the managed fields of the metadata of a Node", func() {
		metadata := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: "uid-1",
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: kubeletManager}}}}

		kept, err := TransformNode(metadata)
		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "node-1",
			UID: "uid-1"}}))
	})

	// nodeOf returns node-1 with the UID, the conditions and the field managers of the status.
	nodeOf := func(uid string, conditions []corev1.NodeCondition, managers ...string) *corev1.Node {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: types.UID(uid)},
			Status: corev1.NodeStatus{Conditions: conditions}}
		for _, manager := range managers {
			node.ManagedFields = append(node.ManagedFields, metav1.ManagedFieldsEntry{Manager: manager,
				Subresource: "status"})
		}

		return node
	}
	ready := corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
		LastHeartbeatTime: metav1.NewTime(start)}
	failed := corev1.NodeCondition{Type: "NodeFailed", Status: corev1.ConditionTrue, Reason: ReasonFailureOpen,
		Message: "Node node-1: DeviceFellOffBus", LastHeartbeatTime: metav1.NewTime(start)}
	changed := func(update func(*corev1.NodeCondition)) corev1.NodeCondition {
		condition := failed
		update(&condition)

		return condition
	}

	DescribeTable("queues the Incident with the name of the Node only when a pass can change something",
		func(queue func(q workqueue.TypedRateLimitingInterface[reconcile.Request]), want bool) {
			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(q.ShutDown)

			queue(q)

			if !want {
				Expect(q.Len()).To(BeZero())

				return
			}

			Expect(q.Len()).To(Equal(1))

			request, _ := q.Get()
			Expect(request).To(Equal(stage.IncidentRequest("node-1")))
		},
		Entry("someone removes a condition of the controller", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, Name),
				ObjectNew: nodeOf("uid-1", []corev1.NodeCondition{ready})}, q)
		}, true),
		Entry("someone changes the message of a condition of the controller",
			func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
				queueChangedNode(context.Background(), event.UpdateEvent{
					ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, Name),
					ObjectNew: nodeOf("uid-1", []corev1.NodeCondition{ready, changed(func(c *corev1.NodeCondition) {
						c.Message = "edited"
					})}, Name)}, q)
			}, true),
		Entry("the controller loses its managed fields", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, Name),
				ObjectNew: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, "someone")}, q)
		}, true),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/the Node is created again
		// The new Node has no condition of the controller, so the pass applies the conditions again.
		Entry("the Node is created again with the same name", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, Name),
				ObjectNew: nodeOf("uid-2", []corev1.NodeCondition{ready})}, q)
		}, true),
		// Only the TTL controller compares the UID of the Node.
		Entry("only the UID changes", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready}),
				ObjectNew: nodeOf("uid-2", []corev1.NodeCondition{ready})}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
		Entry("a heartbeat of the kubelet", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			beat := ready
			beat.LastHeartbeatTime = metav1.NewTime(start.Add(time.Minute))
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{ready, failed}, Name, kubeletManager),
				ObjectNew: nodeOf("uid-1", []corev1.NodeCondition{beat, failed}, Name, kubeletManager)}, q)
		}, false),
		Entry("a time alone of a condition of the controller", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueChangedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", []corev1.NodeCondition{failed}, Name),
				ObjectNew: nodeOf("uid-1", []corev1.NodeCondition{changed(func(c *corev1.NodeCondition) {
					c.LastHeartbeatTime = metav1.NewTime(start.Add(time.Hour))
				})}, Name)}, q)
		}, false),
		Entry("a Node that someone deletes", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueDeletedNode(context.Background(), event.DeleteEvent{Object: nodeOf("uid-1", nil)}, q)
		}, true),
		Entry("a Node that someone creates", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			stage.QueueNewNode(context.Background(), event.CreateEvent{Object: nodeOf("uid-1", nil)}, q)
		}, true),
	)
})

var _ = Describe("The node condition controller in a manager", func() {
	// The manager runs with the cache of the controller, as a user with only the rules of the ClusterRole of the
	// controller in the chart. The watch of the Nodes queues the Incident after a change of a condition: no poll finds it.
	It("applies, repairs and removes the conditions with the rules of the chart", func(ctx SpecContext) {
		name := uniqueName("manager")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))

		startManager(configWithChartRules(ctx))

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

		setFailures(ctx, name, resolvedEntry(v1alpha1.IncidentTypeNodeFailed))
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionFalse))

		deleteIncident(ctx, name)
		Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})
})

var _ = Describe("The node condition controller with the TTL controller", func() {
	// Each controller runs in a pod of its own, with its own manager. The finalizer of this controller must not keep an
	// Incident that the TTL controller deletes.
	It("lets the TTL controller delete the Incident of a deleted Node and of a released node", func(ctx SpecContext) {
		deleted, released := uniqueName("ttl-deleted"), uniqueName("ttl-released")
		for _, name := range []string{deleted, released} {
			createIncident(ctx, name, createNode(ctx, name).UID, nodeFailure(name))
		}

		startManager(env.Config)
		startTTLManager()

		for _, name := range []string{deleted, released} {
			Eventually(func() *corev1.NodeCondition {
				return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
			}).ShouldNot(BeNil())
		}

		deleteNode(ctx, deleted)
		Eventually(func() bool { return gone(ctx, deleted) }).Should(BeTrue())

		// The quarantine stage records its condition for the generation of the resolution: rule 3 of the TTL controller
		// reads it.
		setFailures(ctx, released, resolvedEntry(v1alpha1.IncidentTypeNodeFailed))
		incident := getIncident(ctx, released)
		_, err := stage.Record(ctx, env.Client, incident, "quarantine", &v1alpha1.IncidentStatus{},
			v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionFalse,
				v1alpha1.ReasonSkipped, "set by the spec"))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() bool { return gone(ctx, released) }).Should(BeTrue())
		Expect(typesOf(ctx, released)).To(ConsistOf(corev1.NodeReady))
	})
})

// splitReader reads the Incidents with incidents, and the Nodes with nodes.
type splitReader struct {
	incidents client.Reader
	nodes     client.Reader
}

func (r splitReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok {
		return r.nodes.Get(ctx, key, obj, opts...)
	}

	return r.incidents.Get(ctx, key, obj, opts...)
}

func (r splitReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return r.incidents.List(ctx, list, opts...)
}

// chartRules are the rules of the ClusterRole of the node condition controller in the chart, for the Incidents and the
// Nodes. The ClusterRole of the chart must keep these rules, and needs no other.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "patch"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch"}},
	{APIGroups: []string{""}, Resources: []string{"nodes/status"}, Verbs: []string{"patch"}},
}

// configWithChartRules returns the configuration of a client of a user that has only chartRules. The user of envtest
// impersonates the user.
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

	// The authorizer reads the roles from a cache. The spec waits until it allows the patch of the status of a Node.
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

// startManager runs the controller in a manager with cfg and the cache options of the controller, and stops it after
// the spec.
func startManager(cfg *rest.Config) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(cfg, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), clock.RealClock{}).SetupWithManager(mgr)).To(Succeed())

	run(mgr)
}

// startTTLManager runs the TTL controller in a manager of its own, as its pod does, and stops it after the spec.
func startTTLManager() {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = ttl.CacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(ttl.NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), 24*time.Hour, clock.RealClock{}).
		SetupWithManager(mgr)).To(Succeed())

	run(mgr)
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
