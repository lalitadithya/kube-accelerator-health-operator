package ttl

import (
	"context"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("Rule 1 of the TTL controller: the Node does not exist", func() {
	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/no nodes
	It("deletes the Incident of a Node that does not exist", func(ctx SpecContext) {
		name := uniqueName("no-node")
		createIncident(ctx, name, goneNodeUID, openFailure(name))

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/node added to client after quarantine
	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_EachHold_NeverDeletes/node read forbidden
	It("keeps the Incident of a new Node that the cache does not have yet", func(ctx SpecContext) {
		name := uniqueName("new-node")
		lagging := frozenCache(ctx, name)
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		synced(ctx, informers, name)
		c := clientOf(splitReader{incidents: informers, nodes: lagging})

		_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})
})

var _ = Describe("Rule 2 of the TTL controller: a new Node with the same name", func() {
	It("deletes the Incident of an earlier Node with the same name", func(ctx SpecContext) {
		name := uniqueName("replaced-node")
		earlier := createNode(ctx, name)
		createIncident(ctx, name, earlier.UID, openFailure(name))
		deleteNode(ctx, name)
		Expect(createNode(ctx, name).UID).NotTo(Equal(earlier.UID))

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	It("keeps the Incident of a new Node while the cache has the earlier Node", func(ctx SpecContext) {
		name := uniqueName("cache-has-earlier")
		createNode(ctx, name)
		lagging := frozenCache(ctx, name)
		deleteNode(ctx, name)
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		synced(ctx, informers, name)
		c := clientOf(splitReader{incidents: informers, nodes: lagging})

		_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})
})

var _ = Describe("Rule 3 of the TTL controller: the failures are resolved, and the quarantine is lifted", func() {
	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_IdleObject_DeletedAfterTheIdleTime/released
	It("deletes the Incident at once when the quarantine stage released the node", func(ctx SpecContext) {
		name := uniqueName("resolved")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolvedFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	It("waits until the condition Quarantined has the generation of the Incident", func(ctx SpecContext) {
		name := uniqueName("waiting")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		setFailures(ctx, name, resolvedFailure(name))
		r := newReconciler(cached, clockAt(ctx, name, 0))

		Expect(stage.Reports(getIncident(ctx, name), v1alpha1.ConditionQuarantined, v1alpha1.ReasonUnquarantined)).
			To(BeFalse())
		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())

		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	DescribeTable("keeps the Incident while the pipeline needs it",
		func(ctx SpecContext, entry func(string) v1alpha1.IncidentEntry, status metav1.ConditionStatus, reason string) {
			name := uniqueName("kept")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, entry(name))

			if status != "" {
				recordQuarantine(ctx, name, status, reason)
			}

			Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(gone(ctx, name)).To(BeFalse())
		},
		// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_EachHold_NeverDeletes/open fault
		Entry("an open failure after the release of an earlier quarantine", openFailure, metav1.ConditionFalse,
			v1alpha1.ReasonUnquarantined),
		Entry("resolved failures, and no condition Quarantined: the policy stops the quarantine", resolvedFailure,
			metav1.ConditionStatus(""), ""),
		// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_EachHold_NeverDeletes/quarantined
		Entry("resolved failures, and a quarantine that holds the node until its revalidation succeeds",
			resolvedFailure, metav1.ConditionTrue, v1alpha1.ReasonSucceeded),
	)
})

var _ = Describe("Rule 4 of the TTL controller: no activity for the TTL", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess_ExpiredAfterClockAdvance
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/expiry at exact now → ActionExpired (boundary)
	It("deletes the Incident at the TTL after its last activity whatever its status says, and requeues it until then",
		func(ctx SpecContext) {
			name := uniqueName("expired")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openFailure(name))
			recordQuarantine(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			quarantined := meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions,
				v1alpha1.ConditionQuarantined)
			clk := testingclock.NewFakePassiveClock(quarantined.LastTransitionTime.Add(testTTL - time.Second))
			r := newReconciler(cached, clk)

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: time.Second}))
			Expect(gone(ctx, name)).To(BeFalse())

			clk.SetTime(clk.Now().Add(time.Second))

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/requeue capped at maxRequeueInterval
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IdempotentWhenNotYetExpired
	It("requeues a younger Incident after at most one hour, and writes nothing", func(ctx SpecContext) {
		name := uniqueName("young")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		created := getIncident(ctx, name).ResourceVersion
		clk := clockAt(ctx, name, 0)
		r := newReconciler(cached, clk)

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))

		clk.SetTime(getIncident(ctx, name).CreationTimestamp.Add(testTTL - 30*time.Minute))

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(created))
	})

	It("keeps an Incident past the TTL from its creation until the TTL from the newest transition of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("active")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openFailure(name))
			created := getIncident(ctx, name).CreationTimestamp.Time
			recordAt(ctx, name, "quarantine", v1alpha1.ConditionQuarantined, created.Add(time.Hour))
			recordAt(ctx, name, "drainer", v1alpha1.ConditionDrained, created.Add(2*time.Hour))
			recordAt(ctx, name, "remediation", v1alpha1.ConditionRemediated, created.Add(30*time.Minute))
			clk := clockAt(ctx, name, testTTL+90*time.Minute)
			r := newReconciler(cached, clk)

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
			Expect(gone(ctx, name)).To(BeFalse())

			clk.SetTime(created.Add(testTTL + 2*time.Hour))

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	It("keeps a paused Incident past the TTL, and deletes it after the end of the pause", func(ctx SpecContext) {
		name := uniqueName("paused")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		setPaused(ctx, name, true)
		r := newReconciler(cached, clockAt(ctx, name, 2*testTTL))

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}),
			"only a change of the Incident, such as the end of the pause, can make rule 4 match again")
		Expect(gone(ctx, name)).To(BeFalse())

		setPaused(ctx, name, false)

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	It("deletes a paused Incident by rule 1: the pause stops only rule 4", func(ctx SpecContext) {
		name := uniqueName("paused-deleted")
		createIncident(ctx, name, goneNodeUID, openFailure(name))
		setPaused(ctx, name, true)
		Expect(getIncident(ctx, name).Spec.ResponsePaused).To(BeTrue())

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})
})

var _ = Describe("The delete of the TTL controller", func() {
	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_ObjectChangesBeforeTheDelete_DeletesNothing
	It("does not delete an Incident that the incident service writes between the checks and the delete", func(ctx SpecContext) {
		name := uniqueName("write-before-delete")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolvedFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

		var wrote atomic.Bool

		c := interceptor.NewClient(cached, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch,
			obj client.Object, opts ...client.DeleteOption) error {
			setFailures(ctx, name, openFailure(name))
			wrote.Store(true)

			return c.Delete(ctx, obj, opts...)
		}})

		Expect(pass(ctx, newReconciler(c, clockAt(ctx, name, 0)), name)).
			To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(wrote.Load()).To(BeTrue(), "the pass reached the delete")
		Expect(gone(ctx, name)).To(BeFalse())
	})

	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IgnoresObjectBeingDeleted
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/being deleted → Noop
	It("does not delete again an Incident that waits for the finalizer of a stage", func(ctx SpecContext) {
		name := uniqueName("deleting")
		createIncident(ctx, name, goneNodeUID, resolvedFailure(name))
		markDeleted(ctx, name)
		deleted := getIncident(ctx, name)

		var deletes atomic.Int32

		c := interceptor.NewClient(cached, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch,
			obj client.Object, opts ...client.DeleteOption) error {
			deletes.Add(1)

			return c.Delete(ctx, obj, opts...)
		}})

		Expect(pass(ctx, newReconciler(c, clockAt(ctx, name, testTTL)), name)).To(Equal(reconcile.Result{}))
		Expect(deletes.Load()).To(BeZero())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleted.ResourceVersion))
	})
})

var _ = Describe("The watch of the Nodes of the TTL controller", func() {
	nodeOf := func(name, uid, resourceVersion string) *metav1.PartialObjectMetadata {
		node := nodeMetadata()
		node.ObjectMeta = metav1.ObjectMeta{Name: name, UID: types.UID(uid), ResourceVersion: resourceVersion}

		return node
	}

	DescribeTable("queues the Incidents of the Node by the index of nodeMeta, only when rule 1 or 2 can match",
		func(ctx SpecContext, send func(ctx context.Context, r *Reconciler, node string, q requestQueue), want bool) {
			name := uniqueName("watched")
			createIncident(ctx, name, "uid-1", openFailure(name))
			synced(ctx, informers, name)
			q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(q.ShutDown)

			send(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name, q)

			if !want {
				Expect(q.Len()).To(BeZero())

				return
			}

			Expect(q.Len()).To(Equal(1))

			request, _ := q.Get()
			Expect(request).To(Equal(requestOf(name)))
		},
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/another annotation changes
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a label changes
		Entry("a heartbeat", func(ctx context.Context, r *Reconciler, node string, q requestQueue) {
			r.queueReplacedNode(ctx, event.UpdateEvent{ObjectOld: nodeOf(node, "uid-1", "1"),
				ObjectNew: nodeOf(node, "uid-1", "2")}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/the Node is created again
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/Node created again
		Entry("the Node is created again with the same name",
			func(ctx context.Context, r *Reconciler, node string, q requestQueue) {
				r.queueReplacedNode(ctx, event.UpdateEvent{ObjectOld: nodeOf(node, "uid-1", "1"),
					ObjectNew: nodeOf(node, "uid-2", "2")}, q)
			}, true),
	)
})

var _ = Describe("The TTL controller in a manager", func() {
	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestSetupNodeHealth_OnlyTheChartRules_DeletesIdleObjects
	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/nodes present in lister
	It("deletes the Incidents of a deleted Node, of a replaced Node, and of a released node, with the rules of the chart",
		func(ctx SpecContext) {
			deleted, replaced, released, open := uniqueName("deleted"), uniqueName("replaced"), uniqueName("released"),
				uniqueName("open")
			for _, name := range []string{deleted, replaced, open} {
				createIncident(ctx, name, createNode(ctx, name).UID, openFailure(name))
			}

			createIncident(ctx, released, createNode(ctx, released).UID, resolvedFailure(released))
			recordQuarantine(ctx, released, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

			startManager(ctx, configWithChartRules(ctx))

			Eventually(func() bool { return gone(ctx, released) }).Should(BeTrue())
			Consistently(func() bool {
				return gone(ctx, deleted) || gone(ctx, replaced) || gone(ctx, open)
			}).Should(BeFalse())

			deleteNode(ctx, deleted)
			Eventually(func() bool { return gone(ctx, deleted) }).Should(BeTrue())

			deleteNode(ctx, replaced)
			createNode(ctx, replaced)
			Eventually(func() bool { return gone(ctx, replaced) }).Should(BeTrue())

			Expect(gone(ctx, open)).To(BeFalse())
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

// chartRules are the only rules that the ClusterRole of the TTL controller in the chart needs.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "delete"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch"}},
}

// configWithChartRules returns a configuration of a user with only chartRules, after the authorizer gets the rules.
func configWithChartRules(ctx context.Context) *rest.Config {
	GinkgoHelper()

	user := uniqueName("ttl")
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
				Verb: "delete", Group: v1alpha1.GroupVersion.Group, Resource: "incidents",
			},
		}}
		g.Expect(env.Client.Create(ctx, review)).To(Succeed())
		g.Expect(review.Status.Allowed).To(BeTrue())
	}).Should(Succeed())

	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}

	return cfg
}

// startManager runs the TTL controller with the clients of cfg and a shared cache, as the controller-manager does.
func startManager(ctx context.Context, cfg *rest.Config) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = cacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	c, err := client.New(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: mgr.GetCache()}})
	Expect(err).NotTo(HaveOccurred())

	live, err := client.New(cfg, client.Options{Scheme: env.Scheme, Mapper: mgr.GetRESTMapper()})
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(c, live, testTTL, clock.RealClock{}).SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})
}
