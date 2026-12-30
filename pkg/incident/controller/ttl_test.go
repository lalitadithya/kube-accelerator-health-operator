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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The TTL rule of a released node", func() {
	It("waits until the condition Quarantined has the generation of the Incident", func(ctx SpecContext) {
		name := uniqueName("waiting")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openNodeEntry(name))
		recordQuarantine(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)
		setEntries(ctx, name, resolved(openNodeEntry(name)))
		reconciler := newReconciler(cached, clockAt(ctx, name, 0))

		incident := getIncident(ctx, name)
		released := stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined)
		Expect(released).To(BeFalse())
		Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())

		recordQuarantine(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)

		Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	DescribeTable("keeps the Incident while the pipeline needs it",
		func(
			ctx SpecContext,
			newEntry func(string) incidentv1alpha1.IncidentEntry,
			status metav1.ConditionStatus,
			reason string,
		) {
			name := uniqueName("kept")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, newEntry(name))

			if status != "" {
				recordQuarantine(ctx, name, status, reason)
			}

			Expect(settle(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(gone(ctx, name)).To(BeFalse())
		},
		Entry(
			"an open entry after the release of an earlier quarantine",
			openNodeEntry,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonUnquarantined,
		),
		Entry(
			"resolved entries, and no condition Quarantined: the policy stops the quarantine",
			func(nodeName string) incidentv1alpha1.IncidentEntry { return resolved(openNodeEntry(nodeName)) },
			metav1.ConditionStatus(""),
			"",
		),
		Entry(
			"resolved entries, and a quarantine that holds the node until its revalidation succeeds",
			func(nodeName string) incidentv1alpha1.IncidentEntry { return resolved(openNodeEntry(nodeName)) },
			metav1.ConditionTrue,
			incidentv1alpha1.ReasonSucceeded,
		),
	)
})

var _ = Describe("The rule of an Incident with no impact", func() {
	It("keeps an Incident with no impact for one minute after its creation, with a requeue at the end of the minute, "+
		"then deletes it, and keeps an Incident with an impact",
		func(ctx SpecContext) {
			empty := uniqueName("empty")
			emptyNode := createNode(ctx, empty)
			createIncident(
				ctx,
				empty,
				emptyNode.UID,
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed),
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceDegraded),
				nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, empty),
				nodeEntry(incidentv1alpha1.IncidentTypeNodeDegraded, empty),
			)
			fakeClock := clockAt(ctx, empty, emptyIncidentAge-time.Second)
			reconciler := newReconciler(cached, fakeClock)

			Expect(settle(ctx, reconciler, empty)).To(
				Equal(reconcile.Result{RequeueAfter: time.Second}),
				"the call that created the Incident can still write its first impact",
			)
			Expect(gone(ctx, empty)).To(BeFalse())

			fakeClock.SetTime(fakeClock.Now().Add(time.Second))

			Expect(settle(ctx, reconciler, empty)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, empty)).To(BeTrue(), "the Incident with no impact at one minute")

			open := uniqueName("open")
			openNode := createNode(ctx, open)
			createIncident(ctx, open, openNode.UID, openNodeEntry(open))

			settle(ctx, newReconciler(cached, clockAt(ctx, open, emptyIncidentAge)), open)
			Expect(gone(ctx, open)).To(BeFalse(), "the Incident with an impact at one minute")
		})
})

var _ = Describe("The TTL rule of an Incident with no activity", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess_ExpiredAfterClockAdvance
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/expiry at exact now → ActionExpired (boundary)
	It("deletes the Incident at the TTL after its last activity whatever its status says, and requeues it until then",
		func(ctx SpecContext) {
			name := uniqueName("expired")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openNodeEntry(name))
			recordQuarantine(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			conditions := getIncident(ctx, name).Status.Conditions
			quarantined := meta.FindStatusCondition(conditions, incidentv1alpha1.ConditionQuarantined)
			fakeClock := testingclock.NewFakePassiveClock(quarantined.LastTransitionTime.Add(testTTL - time.Second))
			reconciler := newReconciler(cached, fakeClock)

			Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: time.Second}))
			Expect(gone(ctx, name)).To(BeFalse())

			fakeClock.SetTime(fakeClock.Now().Add(time.Second))

			Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/requeue capped at maxRequeueInterval
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IdempotentWhenNotYetExpired
	It("requeues a younger Incident after at most one hour, with no write in a pass that has nothing to do",
		func(ctx SpecContext) {
			name := uniqueName("young")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openNodeEntry(name))
			fakeClock := clockAt(ctx, name, 0)
			reconciler := newReconciler(cached, fakeClock)

			Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			version := getIncident(ctx, name).ResourceVersion

			fakeClock.SetTime(getIncident(ctx, name).CreationTimestamp.Add(testTTL - 30*time.Minute))

			Expect(pass(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		})

	It("keeps an Incident past the TTL from its creation until the TTL from the newest transition of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("active")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openNodeEntry(name))
			created := getIncident(ctx, name).CreationTimestamp.Time
			recordAt(ctx, name, "quarantine", incidentv1alpha1.ConditionQuarantined, created.Add(time.Hour))
			recordAt(ctx, name, "drainer", incidentv1alpha1.ConditionDrained, created.Add(2*time.Hour))
			recordAt(ctx, name, "remediation", incidentv1alpha1.ConditionRemediated, created.Add(30*time.Minute))
			fakeClock := clockAt(ctx, name, testTTL+90*time.Minute)
			reconciler := newReconciler(cached, fakeClock)

			Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: 30 * time.Minute}))
			Expect(gone(ctx, name)).To(BeFalse())

			fakeClock.SetTime(created.Add(testTTL + 2*time.Hour))

			Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		})

	It("keeps a paused Incident past the TTL, and deletes it after the end of the pause", func(ctx SpecContext) {
		name := uniqueName("paused")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openNodeEntry(name))
		setPaused(ctx, name, true)
		reconciler := newReconciler(cached, clockAt(ctx, name, 2*testTTL))

		Expect(settle(ctx, reconciler, name)).To(
			Equal(reconcile.Result{}),
			"only a change of the Incident, such as the end of the pause, can make the rule match again",
		)
		Expect(gone(ctx, name)).To(BeFalse())

		setPaused(ctx, name, false)

		Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})
})

var _ = Describe("The delete of a TTL rule", func() {
	It("does not delete an Incident that the incident service writes between the checks and the delete",
		func(ctx SpecContext) {
			name := uniqueName("write-before-delete")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, resolved(openNodeEntry(name)))
			recordQuarantine(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)

			var wrote atomic.Bool

			writeBeforeDelete := interceptor.NewClient(cached, interceptor.Funcs{
				Delete: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					setEntries(ctx, name, openNodeEntry(name))
					wrote.Store(true)

					return wrapped.Delete(ctx, obj, opts...)
				},
			})

			Expect(pass(ctx, newReconciler(writeBeforeDelete, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(wrote.Load()).To(BeTrue(), "the pass reached the delete")
			Expect(gone(ctx, name)).To(BeFalse())
		})

	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IgnoresObjectBeingDeleted
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/being deleted → Noop
	It("does not delete again an Incident that waits for the finalizer of another owner", func(ctx SpecContext) {
		name := uniqueName("deleting")
		createIncident(ctx, name, goneNodeUID, resolved(openNodeEntry(name)))
		markDeleted(ctx, name)
		deleted := getIncident(ctx, name)

		var deletes atomic.Int32

		countDeletes := interceptor.NewClient(cached, interceptor.Funcs{
			Delete: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				deletes.Add(1)

				return wrapped.Delete(ctx, obj, opts...)
			},
		})

		Expect(pass(ctx, newReconciler(countDeletes, clockAt(ctx, name, testTTL)), name)).To(Equal(reconcile.Result{}))
		Expect(deletes.Load()).To(BeZero())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleted.ResourceVersion))
	})
})
