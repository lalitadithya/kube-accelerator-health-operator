package app_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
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

// breakerPolicy returns a PipelinePolicy that cordons the node of each entry, with a breaker of one node in its window.
func breakerPolicy(name string) *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "all",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "true",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{},
				},
			}},
			CircuitBreakers: []incidentv1alpha1.CircuitBreaker{{
				Name:                   "nodes",
				MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1)),
			}},
		},
	}
}

// createFailedNode creates the Node and the Incident of a failed GPU of the node, and deletes them at the end.
func createFailedNode(ctx context.Context, nodeName string) {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	create(ctx, node)

	entry := incidentv1alpha1.IncidentEntry{
		Type: incidentv1alpha1.IncidentTypeDeviceFailed,
		Impact: []incidentv1alpha1.Impact{{
			Entity: incidentv1alpha1.EntityOf(incidentv1alpha1.EntitySelector{Kind: "gpu", Match: "gpu-0"}),
			Reason: "GpuXidError",
			Agent:  "monitors/gpu-monitor",
		}},
	}

	create(ctx, &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Spec: incidentv1alpha1.IncidentSpec{
			NodeMeta:  &incidentv1alpha1.NodeMeta{Name: nodeName, UID: node.UID},
			Incidents: []incidentv1alpha1.IncidentEntry{entry},
		},
	})
}

// cordonedNode reads whether the Node is cordoned.
func cordonedNode(ctx context.Context, nodeName string) bool {
	GinkgoHelper()

	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodeName}, node)).To(Succeed())

	return node.Spec.Unschedulable
}

// quarantineReason reads the reason of the condition Quarantined of the Incident of the node, or "" with none.
func quarantineReason(ctx context.Context, nodeName string) string {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodeName}, incident)).To(Succeed())

	return incidentv1alpha1.ConditionReason(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
}

// breakerState reads the state of the breaker of the policy from its ConfigMap, or "" with no ConfigMap.
func breakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) string {
	GinkgoHelper()

	configMap := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: leaseNamespace, Name: policy.Name}

	err := env.Client.Get(ctx, key, configMap)
	if apierrors.IsNotFound(err) {
		return ""
	}

	Expect(err).NotTo(HaveOccurred())

	return configMap.Data[breaker.StateKey(policy.Spec.CircuitBreakers[0].Name)]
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

			By("the leader stops: the other replica takes over before the lease of 60s expires")
			leader.stop()
			Eventually(follower.metric).
				WithArguments(leaderMetric, leaseLabel).
				WithTimeout(10 * time.Second).
				Should(Equal(1.0))

			expectDeletedByTTL(ctx, "released-node-2")
			Expect(follower.metric(reconcileMetric, incidentController)).To(BeNumerically(">", 0))
		})

	It("loads the circuit breakers when a replica becomes the leader, so a new leader keeps the trip of the last leader",
		func(ctx SpecContext) {
			const lease = "quarantine-leader-election"

			leaseLabel := `name="` + lease + `"`
			policy := breakerPolicy("leader-breaker")
			create(ctx, policy)
			DeferCleanup(func(ctx SpecContext) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: leaseNamespace,
						Name:      policy.Name,
					},
				}
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configMap))).To(Succeed())
			})

			flags := []string{
				"--controllers=quarantine",
				"--leader-elect-resource-name=" + lease,
				"--leader-elect-resource-namespace=" + leaseNamespace,
				"--leader-elect-retry-period=500ms",
			}

			leader := startReplica(flags...)
			Eventually(leader.metric).
				WithArguments(leaderMetric, leaseLabel).
				Should(Equal(1.0))

			follower := startReplica(flags...)

			By("the leader quarantines the first node, and trips the breaker at the second node")
			createFailedNode(ctx, "leader-breaker-1")
			Eventually(cordonedNode).
				WithArguments(ctx, "leader-breaker-1").
				Should(BeTrue())

			createFailedNode(ctx, "leader-breaker-2")
			Eventually(breakerState).
				WithArguments(ctx, policy).
				Should(Equal(string(breaker.StateTripped)))

			By("the leader stops: the other replica loads the trip when it becomes the leader")
			leader.stop()
			Eventually(follower.metric).
				WithArguments(leaderMetric, leaseLabel).
				WithTimeout(10 * time.Second).
				Should(Equal(1.0))

			createFailedNode(ctx, "leader-breaker-3")
			Eventually(quarantineReason).
				WithArguments(ctx, "leader-breaker-3").
				Should(Equal(incidentv1alpha1.ReasonInProgress))

			Consistently(func() []bool {
				return []bool{cordonedNode(ctx, "leader-breaker-2"), cordonedNode(ctx, "leader-breaker-3")}
			}).
				WithTimeout(2 * time.Second).
				Should(Equal([]bool{false, false}))
			Expect(quarantineReason(ctx, "leader-breaker-2")).To(Equal(incidentv1alpha1.ReasonInProgress))
		})
})
