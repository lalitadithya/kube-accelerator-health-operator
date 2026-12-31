package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var _ = Describe("The reap of an Incident", func() {
	// NVSentinel: janitor/pkg/ttl/reconciler_test.go: TestReconciler_DeletesExpiredResource
	DescribeTable("deletes the Incident that a TTL rule matches in the first reconcile, also while a stage holds the "+
		"lock of the Incident",
		func(ctx SpecContext, prepare func(ctx context.Context, name string) *testingclock.FakePassiveClock) {
			name := uniqueName("reap")
			fakeClock := prepare(ctx, name)

			holder := getIncident(ctx, name)
			locked, _, err := incidentlock.TryLock(ctx, sharedtypes.RemediationController, holder)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
			DeferCleanup(incidentlock.Unlock, holder)

			Expect(reconcileOnce(ctx, newReconciler(cached, fakeClock), name)).To(Equal(reconcile.Result{}))
			Expect(gone(ctx, name)).To(BeTrue())
		},
		Entry(
			"the impacts are resolved, and the quarantine stage unquarantined the node",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, resolved(unresolvedNodeEntry(name)))
				recordQuarantine(ctx, name, incidentv1alpha1.ReasonUnquarantined)

				return clockAt(ctx, name, 0)
			},
		),
		Entry(
			"the unresolved Incident had no activity for the TTL",
			func(ctx context.Context, name string) *testingclock.FakePassiveClock {
				createIncident(ctx, name, createNode(ctx, name).UID, unresolvedNodeEntry(name))

				return clockAt(ctx, name, testTTL)
			},
		),
	)
})
