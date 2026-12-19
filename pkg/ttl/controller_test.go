package ttl

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("Rule 1 of the TTL controller: the Node does not exist", func() {
	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/no nodes
	It("deletes the Incident of a Node that does not exist", func(ctx SpecContext) {
		name := uniqueName("no-node")
		createIncident(ctx, name, "", openFailure(name))

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/nodes present in lister
	It("keeps the Incident of a Node that exists, and deletes it after the deletion of the Node", func(ctx SpecContext) {
		name := uniqueName("deleted-node")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		r := newReconciler(cached, clockAt(ctx, name, 0))

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())

		deleteNode(ctx, name)

		Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/node added to client after quarantine
	// The cache does not have the new Node yet. The read from the API server finds it.
	It("keeps the Incident of a new Node that the cache does not have yet", func(ctx SpecContext) {
		name := uniqueName("new-node")
		createIncident(ctx, name, "", openFailure(name))
		lagging := clientOf(frozenCache(ctx, name))
		createNode(ctx, name)

		_, err := newReconciler(lagging, clockAt(ctx, name, 0)).Reconcile(ctx, stage.IncidentRequest(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})

	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_EachHold_NeverDeletes/node read forbidden
	It("returns the error of a read of the Node that fails, and deletes nothing", func(ctx SpecContext) {
		name := uniqueName("forbidden-node")
		createIncident(ctx, name, "", openFailure(name))
		live := interceptor.NewClient(env.Client, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
			key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, key.Name, errors.New("no access"))
			}

			return c.Get(ctx, key, obj, opts...)
		}})
		synced(ctx, informers, name)

		_, err := NewReconciler(cached, live, testTTL, clockAt(ctx, name, 0)).Reconcile(ctx,
			stage.IncidentRequest(name))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "error: %v", err)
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

	It("keeps an Incident with no node UID, whatever the UID of the Node", func(ctx SpecContext) {
		name := uniqueName("no-node-uid")
		createNode(ctx, name)
		createIncident(ctx, name, "", openFailure(name))

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).
			To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())
	})

	// The cache still has the earlier Node. The incident service wrote the Incident of the new Node, so the read from the API
	// server keeps it.
	It("keeps the Incident of a new Node while the cache has the earlier Node", func(ctx SpecContext) {
		name := uniqueName("cache-has-earlier")
		createNode(ctx, name)
		lagging := frozenCache(ctx, name)
		deleteNode(ctx, name)
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		synced(ctx, informers, name)
		c := clientOf(splitReader{incidents: informers, nodes: lagging})

		_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, stage.IncidentRequest(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})
})

var _ = Describe("Rule 3 of the TTL controller: the failures are resolved, and no quarantine holds the node", func() {
	// The finalizer of the quarantine stage lifts a quarantine that holds at the delete, so rule 3 waits for no idle
	// time. Rule 3 reads the condition Quarantined only when it has the generation of the Incident: the quarantine
	// stage decided on the current spec.
	DescribeTable("deletes the Incident at once",
		func(ctx SpecContext, status metav1.ConditionStatus, reason string) {
			name := uniqueName("resolved")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, resolvedFailure())

			if status != "" {
				recordQuarantine(ctx, name, status, reason)
			}

			Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		},
		// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_IdleObject_DeletedAfterTheIdleTime/released
		// NVSentinel deletes the object after an idle time of 60 minutes.
		Entry("when the quarantine stage released the node", metav1.ConditionFalse, v1alpha1.ReasonUnquarantined),
		Entry("when the failures were resolved before the quarantine applied", metav1.ConditionFalse,
			v1alpha1.ReasonSkipped),
	)

	// Each link of the chain: rule 3 waits until the quarantine stage records the generation of the Incident.
	It("waits until the condition Quarantined has the generation of the Incident", func(ctx SpecContext) {
		name := uniqueName("waiting")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		setFailures(ctx, name, resolvedFailure())
		r := newReconciler(cached, clockAt(ctx, name, 0))

		Expect(stage.CaughtUp(getIncident(ctx, name), v1alpha1.ConditionQuarantined)).To(BeFalse())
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
		Entry("an open failure before the quarantine", openFailure, metav1.ConditionStatus(""), ""),
		// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_EachHold_NeverDeletes/quarantined
		Entry("an open failure, and a quarantine that holds the node", openFailure, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded),
		Entry("an open failure after the release of an earlier quarantine", openFailure, metav1.ConditionFalse,
			v1alpha1.ReasonUnquarantined),
		// A stage that its policy stops writes nothing. So only rule 4 deletes the Incident.
		Entry("resolved failures, and no condition Quarantined: the policy stops the quarantine",
			func(string) v1alpha1.IncidentEntry { return resolvedFailure() }, metav1.ConditionStatus(""), ""),
		Entry("resolved failures, and a quarantine that waits for the validation of the node",
			func(string) v1alpha1.IncidentEntry { return resolvedFailure() }, metav1.ConditionFalse,
			v1alpha1.ReasonPaused),
		Entry("resolved failures, and a quarantine that holds a node that failed its validation",
			func(string) v1alpha1.IncidentEntry { return resolvedFailure() }, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded),
		Entry("resolved failures, and no condition Quarantined yet",
			func(string) v1alpha1.IncidentEntry { return resolvedFailure() }, metav1.ConditionStatus(""), ""),
	)
})

var _ = Describe("Rule 4 of the TTL controller: the TTL", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess_ExpiredAfterClockAdvance
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/expiry at exact now → ActionExpired (boundary)
	// The TTL counts from the creation of the Incident, so a restart of the controller does not delay a delete.
	It("deletes the Incident at the TTL whatever its status says, and requeues it until then", func(ctx SpecContext) {
		name := uniqueName("expired")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		clk := clockAt(ctx, name, testTTL-time.Second)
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
})

var _ = Describe("The delete of the TTL controller", func() {
	// The cache has a resolved Incident that rule 3 matches, and the API server has a newer version. Step 4 reads
	// nothing again: the delete has the preconditions of the version that the pass read, and the API server refuses
	// it. The event of the newer version queues the next pass.
	DescribeTable("does not delete a version that the cache has and the API server does not",
		func(ctx SpecContext, write func(ctx context.Context, name string)) {
			name := uniqueName("stale-cache")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, resolvedFailure())
			recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonSkipped)
			lagging := frozenCache(ctx, name)
			write(ctx, name)

			var deletes atomic.Int32

			c := interceptor.NewClient(clientOf(lagging), interceptor.Funcs{Delete: func(ctx context.Context,
				c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				deletes.Add(1)

				return c.Delete(ctx, obj, opts...)
			}})

			_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, stage.IncidentRequest(name))
			Expect(err).NotTo(HaveOccurred())
			Expect(deletes.Load()).To(Equal(int32(1)), "one conditional delete")
			Expect(gone(ctx, name)).To(BeFalse())
		},
		Entry("when the incident service opened a failure again", func(ctx context.Context, name string) {
			setFailures(ctx, name, openFailure(name))
		}),
		Entry("when the newer version still matches the rule", func(ctx context.Context, name string) {
			recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		}),
	)

	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestNodeHealthIdle_ObjectChangesBeforeTheDelete_DeletesNothing
	It("does not delete an Incident that the incident service writes between the checks and the delete", func(ctx SpecContext) {
		name := uniqueName("write-before-delete")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolvedFailure())
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonSkipped)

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

	// With the default propagation, the garbage collector deletes the requests that the Incident controls.
	It("deletes the version that it checked, with the default propagation", func(ctx SpecContext) {
		name := uniqueName("conditional")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolvedFailure())
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonSkipped)
		incident := getIncident(ctx, name)

		var options client.DeleteOptions

		c := interceptor.NewClient(cached, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch,
			obj client.Object, opts ...client.DeleteOption) error {
			options.ApplyOptions(opts)

			return c.Delete(ctx, obj, opts...)
		}})

		Expect(pass(ctx, newReconciler(c, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
		Expect(options.Preconditions).To(Equal(&metav1.Preconditions{UID: &incident.UID,
			ResourceVersion: &incident.ResourceVersion}))
		Expect(options.PropagationPolicy).To(BeNil())
	})

	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IgnoresObjectBeingDeleted
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/being deleted → Noop
	It("does not delete again an Incident that waits for the finalizer of the quarantine stage", func(ctx SpecContext) {
		name := uniqueName("deleting")
		createIncident(ctx, name, "", resolvedFailure())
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

	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IgnoresNotFound
	It("ends the pass with no error for an Incident that is gone", func(ctx SpecContext) {
		result, err := newReconciler(cached, testingclock.NewFakePassiveClock(time.Now())).Reconcile(ctx,
			stage.IncidentRequest(uniqueName("gone")))
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
	})
})

var _ = Describe("The watch of the Nodes of the TTL controller", func() {
	// nodeOf returns the metadata of a Node of the cache: node-1 with a UID, a resourceVersion, labels and annotations.
	nodeOf := func(uid, resourceVersion string, labels, annotations map[string]string) *metav1.PartialObjectMetadata {
		node := nodeMetadata()
		node.ObjectMeta = metav1.ObjectMeta{Name: "node-1", UID: types.UID(uid), ResourceVersion: resourceVersion,
			Labels: labels, Annotations: annotations}

		return node
	}

	DescribeTable("queues the Incident with the name of the Node only when rule 1 or 2 can match",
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
		Entry("a Node that someone deletes", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueDeletedNode(context.Background(), event.DeleteEvent{Object: nodeOf("uid-1", "1", nil, nil)}, q)
		}, true),
		Entry("a Node that someone creates", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			stage.QueueNewNode(context.Background(), event.CreateEvent{Object: nodeOf("uid-1", "1", nil, nil)}, q)
		}, true),
		Entry("a Node of the first list of the cache", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			stage.QueueNewNode(context.Background(), event.CreateEvent{Object: nodeOf("uid-1", "1", nil, nil),
				IsInInitialList: true}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a heartbeat
		Entry("a heartbeat", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueReplacedNode(context.Background(), event.UpdateEvent{ObjectOld: nodeOf("uid-1", "1", nil, nil),
				ObjectNew: nodeOf("uid-1", "2", nil, nil)}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/another annotation changes
		Entry("an annotation changes", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueReplacedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", "1", nil, map[string]string{"other": "a"}),
				ObjectNew: nodeOf("uid-1", "2", nil, map[string]string{"other": "b"})}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/a label changes
		Entry("a label changes", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueReplacedNode(context.Background(), event.UpdateEvent{
				ObjectOld: nodeOf("uid-1", "1", map[string]string{"drain": "a"}, nil),
				ObjectNew: nodeOf("uid-1", "2", map[string]string{"drain": "b"}, nil)}, q)
		}, false),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_NodeChanges_QueueOnlyANewUIDOrNewFaults/the Node is created again
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNodeChangeQueuesPass_UIDOrQuarantineAnnotationChanges_QueuesThePass/Node created again
		// A relist delivers a Node that someone created again as an update.
		Entry("the Node is created again with the same name", func(q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			queueReplacedNode(context.Background(), event.UpdateEvent{ObjectOld: nodeOf("uid-1", "1", nil, nil),
				ObjectNew: nodeOf("uid-2", "2", nil, nil)}, q)
		}, true),
	)
})

var _ = Describe("The TTL controller in a manager", func() {
	// NVSentinel: janitor/pkg/ttl/nodehealth_test.go: TestSetupNodeHealth_OnlyTheChartRules_DeletesIdleObjects
	// The manager runs as a user with only the rules of the ClusterRole of the TTL controller in the chart. The Node watch
	// queues the Incident of a deleted Node, and of a Node that someone created again: no poll finds them.
	It("deletes the Incidents of a deleted Node, of a replaced Node, and of a released node, with the rules of the chart",
		func(ctx SpecContext) {
			deleted, replaced, released, open := uniqueName("deleted"), uniqueName("replaced"), uniqueName("released"),
				uniqueName("open")
			for _, name := range []string{deleted, replaced, open} {
				createIncident(ctx, name, createNode(ctx, name).UID, openFailure(name))
			}

			createIncident(ctx, released, createNode(ctx, released).UID, resolvedFailure())
			recordQuarantine(ctx, released, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

			startManager(configWithChartRules(ctx))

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

// splitReader reads the Incidents with incidents, and the metadata of the Nodes with nodes.
type splitReader struct {
	incidents client.Reader
	nodes     client.Reader
}

func (r splitReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*metav1.PartialObjectMetadata); ok {
		return r.nodes.Get(ctx, key, obj, opts...)
	}

	return r.incidents.Get(ctx, key, obj, opts...)
}

func (r splitReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return r.incidents.List(ctx, list, opts...)
}

// chartRules are the rules of the ClusterRole of the TTL controller in the chart, for the Incidents and the Nodes. The
// ClusterRole of the chart must keep these rules, and needs no other.
var chartRules = []rbacv1.PolicyRule{
	{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"incidents"},
		Verbs: []string{"get", "list", "watch", "delete"}},
	{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list", "watch"}},
}

// configWithChartRules returns the configuration of a client of a user that has only chartRules. The user of envtest
// impersonates the user.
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

	// The authorizer reads the roles from a cache. The spec waits until it allows the delete.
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

// startManager runs the TTL controller in a manager with cfg, as the controller-manager does, and stops it after the
// spec.
func startManager(cfg *rest.Config) {
	GinkgoHelper()

	options := env.ManagerOptions()
	options.Cache = CacheOptions()

	mgr, err := ctrl.NewManager(cfg, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), testTTL, clock.RealClock{}).SetupWithManager(mgr)).
		To(Succeed())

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
