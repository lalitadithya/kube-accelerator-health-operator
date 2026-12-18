package app_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The metrics that tell which replica runs the controller. controller-runtime adds the metrics of a controller when
// the controller starts, and only the leader starts it.
const (
	leaderMetric    = "leader_election_master_status"
	reconcileMetric = "controller_runtime_reconcile_total"
	ttlController   = `controller="incident-ttl"`
)

// expectDeletedByTTL creates the Incident of a node that does not exist, and waits until the TTL controller deletes it
// with rule 1.
func expectDeletedByTTL(ctx context.Context, node string) {
	GinkgoHelper()

	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())

	Eventually(ctx, func() error {
		return env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident)
	}).WithTimeout(30 * time.Second).Should(Satisfy(apierrors.IsNotFound))
}

// The replicas of a controller elect a leader with the lease of the controller. The leader releases the lease when it
// stops, so the other replica takes over before the lease expires.
var _ = Describe("The leader election of a controller", func() {
	It("runs the controller in exactly one of two replicas, and in the other after the leader stops",
		func(ctx SpecContext) {
			const lease = "ttl-leader-election"

			leaseLabel := `name="` + lease + `"`
			flags := []string{"--controller=ttl", "--leader-elect-resource-name=" + lease,
				"--leader-elect-resource-namespace=" + leaseNamespace, "--leader-elect-retry-period=500ms"}

			leader := startReplica(flags...)
			Eventually(leader.metric).WithArguments(leaderMetric, leaseLabel).Should(Equal(1.0))

			follower := startReplica(flags...)

			By("the leader deletes the Incident of a Node that does not exist, and the other replica runs no controller")
			expectDeletedByTTL(ctx, "gone-node-1")
			Expect(leader.metric(reconcileMetric, ttlController)).To(BeNumerically(">", 0))
			Expect(follower.metric(reconcileMetric, ttlController)).To(Equal(-1.0))
			Expect(follower.metric(leaderMetric, leaseLabel)).NotTo(Equal(1.0))

			By("the leader stops: the other replica takes over before the lease of 15s expires")
			leader.stop()
			Eventually(follower.metric).WithArguments(leaderMetric, leaseLabel).WithTimeout(10 * time.Second).
				Should(Equal(1.0))

			expectDeletedByTTL(ctx, "gone-node-2")
			Expect(follower.metric(reconcileMetric, ttlController)).To(BeNumerically(">", 0))
		})
})
