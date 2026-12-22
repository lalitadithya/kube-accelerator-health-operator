package controller

import (
	"context"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The TTL rules of a Node that is gone or replaced", func() {
	// Kubernetes: pkg/controller/podgc/gc_controller_test.go: TestGCOrphaned/node added to client after quarantine
	It("keep the Incident of a new Node that the cache does not have yet", func(ctx SpecContext) {
		name := uniqueName("new-node")
		lagging := frozenCache(ctx, name)
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		synced(ctx, informers, name)
		c := clientOf(splitReader{incidents: informers, nodes: lagging})

		_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})

	It("keep the Incident of a new Node while the cache has the earlier Node", func(ctx SpecContext) {
		name := uniqueName("cache-has-earlier")
		createNode(ctx, name)
		lagging := frozenCache(ctx, name)
		deleteNode(ctx, name)
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		synced(ctx, informers, name)
		c := clientOf(splitReader{incidents: informers, nodes: lagging})

		_, err := newReconciler(c, clockAt(ctx, name, 0)).Reconcile(ctx, requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(gone(ctx, name)).To(BeFalse())
	})
})

var _ = Describe("The TTL rule of a released node", func() {
	It("waits until the condition Quarantined has the generation of the Incident", func(ctx SpecContext) {
		name := uniqueName("waiting")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		setFailures(ctx, name, resolved(nodeFailure(name)))
		r := newReconciler(cached, clockAt(ctx, name, 0))

		Expect(stage.Reports(getIncident(ctx, name), v1alpha1.ConditionQuarantined, v1alpha1.ReasonUnquarantined)).
			To(BeFalse())
		Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())

		recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

		Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{}))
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

			Expect(settle(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(gone(ctx, name)).To(BeFalse())
		},
		Entry("an open failure after the release of an earlier quarantine", nodeFailure, metav1.ConditionFalse,
			v1alpha1.ReasonUnquarantined),
		Entry("resolved failures, and no condition Quarantined: the policy stops the quarantine",
			func(node string) v1alpha1.IncidentEntry { return resolved(nodeFailure(node)) },
			metav1.ConditionStatus(""), ""),
		Entry("resolved failures, and a quarantine that holds the node until its revalidation succeeds",
			func(node string) v1alpha1.IncidentEntry { return resolved(nodeFailure(node)) }, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded),
	)
})

var _ = Describe("The TTL rule of an Incident with no activity", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess_ExpiredAfterClockAdvance
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/expiry at exact now → ActionExpired (boundary)
	It("deletes the Incident at the TTL after its last activity whatever its status says, and requeues it until then",
		func(ctx SpecContext) {
			name := uniqueName("expired")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			recordQuarantine(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			quarantined := meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions,
				v1alpha1.ConditionQuarantined)
			clk := testingclock.NewFakePassiveClock(quarantined.LastTransitionTime.Add(testTTL - time.Second))
			r := newReconciler(cached, clk)

			Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: time.Second}))
			Expect(gone(ctx, name)).To(BeFalse())

			clk.SetTime(clk.Now().Add(time.Second))

			Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/requeue capped at maxRequeueInterval
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IdempotentWhenNotYetExpired
	It("requeues a younger Incident after at most one hour, with no write in a pass that has nothing to do",
		func(ctx SpecContext) {
			name := uniqueName("young")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			clk := clockAt(ctx, name, 0)
			r := newReconciler(cached, clk)

			Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			version := getIncident(ctx, name).ResourceVersion

			clk.SetTime(getIncident(ctx, name).CreationTimestamp.Add(testTTL - 30*time.Minute))

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		})

	It("keeps an Incident past the TTL from its creation until the TTL from the newest transition of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("active")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			created := getIncident(ctx, name).CreationTimestamp.Time
			recordAt(ctx, name, "quarantine", v1alpha1.ConditionQuarantined, created.Add(time.Hour))
			recordAt(ctx, name, "drainer", v1alpha1.ConditionDrained, created.Add(2*time.Hour))
			recordAt(ctx, name, "remediation", v1alpha1.ConditionRemediated, created.Add(30*time.Minute))
			clk := clockAt(ctx, name, testTTL+90*time.Minute)
			r := newReconciler(cached, clk)

			Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
			Expect(gone(ctx, name)).To(BeFalse())

			clk.SetTime(created.Add(testTTL + 2*time.Hour))

			Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	It("keeps a paused Incident past the TTL, and deletes it after the end of the pause", func(ctx SpecContext) {
		name := uniqueName("paused")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		setPaused(ctx, name, true)
		r := newReconciler(cached, clockAt(ctx, name, 2*testTTL))

		Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{}),
			"only a change of the Incident, such as the end of the pause, can make the rule match again")
		Expect(gone(ctx, name)).To(BeFalse())

		setPaused(ctx, name, false)

		Expect(settle(ctx, r, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	It("does not stop the rule of a gone Node in a paused Incident", func(ctx SpecContext) {
		name := uniqueName("paused-deleted")
		createIncident(ctx, name, goneNodeUID, nodeFailure(name))
		setPaused(ctx, name, true)
		Expect(getIncident(ctx, name).Spec.ResponsePaused).To(BeTrue())

		Expect(pass(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})
})

var _ = Describe("The delete of a TTL rule", func() {
	It("does not delete an Incident that the incident service writes between the checks and the delete",
		func(ctx SpecContext) {
			name := uniqueName("write-before-delete")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, resolved(nodeFailure(name)))
			recordQuarantine(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)

			var wrote atomic.Bool

			c := interceptor.NewClient(cached, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch,
				obj client.Object, opts ...client.DeleteOption) error {
				setFailures(ctx, name, nodeFailure(name))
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
	It("does not delete again an Incident that waits for the finalizer of another owner", func(ctx SpecContext) {
		name := uniqueName("deleting")
		createIncident(ctx, name, goneNodeUID, resolved(nodeFailure(name)))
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
