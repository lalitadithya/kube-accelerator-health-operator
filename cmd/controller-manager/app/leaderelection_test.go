package app_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The metrics that tell which replica runs the controller.
const (
	// leaderMetric is 1 on the leader of a lease.
	leaderMetric = "leader_election_master_status"
	// reconcileMetric counts the passes of a controller.
	reconcileMetric = "controller_runtime_reconcile_total"
	// incidentController is the label of the incident controller.
	incidentController = `controller="incident-controller"`
)

// expectDeletedByTTL creates the Incident of a released node with no entry, and waits until a TTL rule deletes it.
func expectDeletedByTTL(ctx context.Context, nodeName string) {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Spec: incidentv1alpha1.IncidentSpec{
			NodeMeta: &incidentv1alpha1.NodeMeta{Name: nodeName, UID: types.UID("uid-of-" + nodeName)},
		},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())

	incident.Status.Conditions = []metav1.Condition{{
		Type:               incidentv1alpha1.ConditionQuarantined,
		Status:             metav1.ConditionFalse,
		Reason:             incidentv1alpha1.ReasonUnquarantined,
		Message:            "Unquarantined",
		ObservedGeneration: incident.Generation,
		LastTransitionTime: metav1.Now(),
	}}
	Expect(env.Client.Status().Update(ctx, incident)).To(Succeed())

	Eventually(ctx, func() error {
		return env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident)
	}).
		WithTimeout(30 * time.Second).
		Should(Satisfy(apierrors.IsNotFound))
}

// The leader election of the replicas, with one lease that the leader releases when it stops.
var _ = Describe("The leader election of the controller-manager", func() {
	It("runs the controllers in exactly one of two replicas, and in the other after the leader stops",
		func(ctx SpecContext) {
			const lease = "incident-leader-election"

			leaseLabel := `name="` + lease + `"`
			flags := []string{
				"--controllers=incident",
				"--leader-elect-resource-name=" + lease,
				"--leader-elect-resource-namespace=" + leaseNamespace,
				"--leader-elect-retry-period=500ms",
			}

			leader := startReplica(flags...)
			Eventually(leader.metric).
				WithArguments(leaderMetric, leaseLabel).
				Should(Equal(1.0))

			follower := startReplica(flags...)

			By("the leader deletes the Incident of a released node, and the other replica runs no controller")
			expectDeletedByTTL(ctx, "released-node-1")
			Expect(leader.metric(reconcileMetric, incidentController)).To(BeNumerically(">", 0))
			Expect(follower.metric(reconcileMetric, incidentController)).To(Equal(-1.0))
			Expect(follower.metric(leaderMetric, leaseLabel)).NotTo(Equal(1.0))

			By("the leader stops: the other replica takes over before the lease of 15s expires")
			leader.stop()
			Eventually(follower.metric).
				WithArguments(leaderMetric, leaseLabel).
				WithTimeout(10 * time.Second).
				Should(Equal(1.0))

			expectDeletedByTTL(ctx, "released-node-2")
			Expect(follower.metric(reconcileMetric, incidentController)).To(BeNumerically(">", 0))
		})
})
