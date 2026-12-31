package controller

import (
	"context"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The TTL rule of an unquarantined node", func() {
	It("waits until the condition Quarantined has the generation of the Incident", func(ctx SpecContext) {
		name := uniqueName("waiting")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, unresolvedNodeEntry(name))
		recordQuarantine(ctx, name, incidentv1alpha1.ReasonUnquarantined)
		setEntries(ctx, name, resolved(unresolvedNodeEntry(name)))
		reconciler := newReconciler(cached, clockAt(ctx, name, 0))

		incident := getIncident(ctx, name)
		unquarantined := stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined)
		Expect(unquarantined).To(BeFalse())
		Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
		Expect(gone(ctx, name)).To(BeFalse())

		recordQuarantine(ctx, name, incidentv1alpha1.ReasonUnquarantined)

		Expect(settle(ctx, reconciler, name)).To(Equal(reconcile.Result{}))
		Expect(gone(ctx, name)).To(BeTrue())
	})

	DescribeTable("keeps the Incident while the pipeline needs it",
		func(
			ctx SpecContext,
			newEntry func(string) incidentv1alpha1.IncidentEntry,
			reason string,
		) {
			name := uniqueName("kept")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, newEntry(name))

			if reason != "" {
				recordQuarantine(ctx, name, reason)
			}

			Expect(settle(ctx, newReconciler(cached, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(gone(ctx, name)).To(BeFalse())
		},
		Entry(
			"an unresolved entry after the unquarantine of an earlier quarantine",
			unresolvedNodeEntry,
			incidentv1alpha1.ReasonUnquarantined,
		),
		Entry(
			"resolved entries, and no condition Quarantined: the policy stops the quarantine",
			func(nodeName string) incidentv1alpha1.IncidentEntry { return resolved(unresolvedNodeEntry(nodeName)) },
			"",
		),
		Entry(
			"resolved entries, and a quarantine that holds the node until its revalidation succeeds",
			func(nodeName string) incidentv1alpha1.IncidentEntry { return resolved(unresolvedNodeEntry(nodeName)) },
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

			unresolved := uniqueName("unresolved")
			unresolvedNode := createNode(ctx, unresolved)
			createIncident(ctx, unresolved, unresolvedNode.UID, unresolvedNodeEntry(unresolved))

			settle(ctx, newReconciler(cached, clockAt(ctx, unresolved, emptyIncidentAge)), unresolved)
			Expect(gone(ctx, unresolved)).To(BeFalse(), "the Incident with an impact at one minute")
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
			createIncident(ctx, name, node.UID, unresolvedNodeEntry(name))
			recordQuarantine(ctx, name, incidentv1alpha1.ReasonSucceeded)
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

	It("keeps an Incident past the TTL from its creation until the TTL from the newest transition of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("recent-transitions")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, unresolvedNodeEntry(name))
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
		createIncident(ctx, name, node.UID, unresolvedNodeEntry(name))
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
			createIncident(ctx, name, node.UID, resolved(unresolvedNodeEntry(name)))
			recordQuarantine(ctx, name, incidentv1alpha1.ReasonUnquarantined)

			var wrote atomic.Bool

			writeBeforeDelete := interceptor.NewClient(cached, interceptor.Funcs{
				Delete: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					setEntries(ctx, name, unresolvedNodeEntry(name))
					wrote.Store(true)

					return wrapped.Delete(ctx, obj, opts...)
				},
			})

			Expect(reconcileOnce(ctx, newReconciler(writeBeforeDelete, clockAt(ctx, name, 0)), name)).
				To(Equal(reconcile.Result{RequeueAfter: maxRequeueInterval}))
			Expect(wrote.Load()).To(BeTrue(), "the reconcile reached the delete")
			Expect(gone(ctx, name)).To(BeFalse())
		})

	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_IgnoresObjectBeingDeleted
	// NVSentinel: janitor/pkg/ttl/ttl_test.go: TestProcess/being deleted → Noop
	It("writes nothing to an Incident that waits for the finalizer of another owner: no second delete, and no resolve "+
		"of an impact after Remediated is Succeeded",
		func(ctx SpecContext) {
			name := uniqueName("deleting")
			createIncident(
				ctx,
				name,
				goneNodeUID,
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, withTests(gpuImpact("GPU-0", xidError))),
			)
			markDeleted(ctx, name)
			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			deleted := getIncident(ctx, name)

			var deletes atomic.Int32

			countDeletes := interceptor.NewClient(cached, interceptor.Funcs{
				Delete: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					deletes.Add(1)

					return wrapped.Delete(ctx, obj, opts...)
				},
			})

			Expect(reconcileOnce(ctx, newReconciler(countDeletes, clockAt(ctx, name, testTTL)), name)).
				To(Equal(reconcile.Result{}))
			Expect(deletes.Load()).To(BeZero())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleted.ResourceVersion))
		})
})
