package app_test

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// The reasons of the failures of the specs.
const (
	// xidReason is the reason of a failure that the rule of breakerPolicy quarantines.
	xidReason = "GpuXidError"
	// nvlinkReason is the reason of a failure that the rule of openPolicy quarantines.
	nvlinkReason = "GpuNvlinkWatch"
)

// deleteLeaseAfterSpec deletes the lease of the leader election after the spec, when its replicas are gone.
func deleteLeaseAfterSpec() {
	DeferCleanup(func(ctx SpecContext) {
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: leaseNamespace, Name: sharedtypes.ControllerManagerLease}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, lease))).To(Succeed())
	})
}

// leaseHolder returns the identity of the replica that holds the lease of the leader election, or "" with none.
func leaseHolder(ctx context.Context) string {
	GinkgoHelper()

	lease := &coordinationv1.Lease{}
	key := client.ObjectKey{Namespace: leaseNamespace, Name: sharedtypes.ControllerManagerLease}

	err := env.Client.Get(ctx, key, lease)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ""
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

// expectDeletedByTTL creates the Incident of an unquarantined node with no entry, and waits for its TTL delete.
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
				Quarantine: &incidentv1alpha1.QuarantinePolicy{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
				},
				CircuitBreaker: &incidentv1alpha1.CircuitBreakerPolicy{
					Enabled:                true,
					MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1)),
				},
			}},
		},
	}
}

// noBreakerPolicy returns a PipelinePolicy whose rule, of a higher priority and no breaker, cordons for nvlinkReason.
func noBreakerPolicy(name string) *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:     "nvlink",
				Priority: 10,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.impact.exists(i, i.reason == '" + nvlinkReason + "')",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantinePolicy{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
				},
			}},
		},
	}
}

// createFailedNode creates the Node and the Incident of a GPU failure of reason, and deletes them at the end.
func createFailedNode(ctx context.Context, nodeName, reason string) {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	create(ctx, node)

	entry := incidentv1alpha1.IncidentEntry{
		Type: incidentv1alpha1.IncidentTypeDeviceFailed,
		Impact: []incidentv1alpha1.Impact{{
			Entity: incidentv1alpha1.EntityOf(incidentv1alpha1.EntitySelector{Kind: "gpu", Match: "gpu-0"}),
			Reason: reason,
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

// breakerState reads the state of the breaker of the first rule of the policy from its ConfigMap, or "" with none.
func breakerState(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy) string {
	GinkgoHelper()

	configMap := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: leaseNamespace, Name: breaker.ConfigMapName(policy.Spec.Rules[0].Name)}

	err := env.Client.Get(ctx, key, configMap)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ""
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return configMap.Data[breaker.StateKey]
}

// The leader election of the replicas, with one lease that the leader releases when it stops.
var _ = Describe("The leader election of the controller-manager", func() {
	It("loads the circuit breakers when a replica becomes the leader, so a new leader keeps the trip of the last leader",
		func(ctx SpecContext) {
			deleteLeaseAfterSpec()

			policy := breakerPolicy("leader-breaker")
			create(ctx, policy)
			create(ctx, noBreakerPolicy("leader-no-breaker"))
			DeferCleanup(func(ctx SpecContext) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: leaseNamespace,
						Name:      breaker.ConfigMapName(policy.Spec.Rules[0].Name),
					},
				}
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configMap))).To(Succeed())
			})

			flags := []string{"--controllers=quarantine", "--leader-elect-retry-period=500ms"}

			leader := startReplica(flags...)
			Eventually(leaseHolder).
				WithArguments(ctx).
				ShouldNot(BeEmpty())

			firstLeader := leaseHolder(ctx)

			startReplica(flags...)

			By("the leader quarantines the first node, and trips the breaker at the second node")
			createFailedNode(ctx, "leader-breaker-1", xidReason)
			Eventually(cordonedNode).
				WithArguments(ctx, "leader-breaker-1").
				Should(BeTrue())

			createFailedNode(ctx, "leader-breaker-2", xidReason)
			Eventually(breakerState).
				WithArguments(ctx, policy).
				Should(Equal(string(breaker.StateTripped)))

			By("the leader stops: the other replica loads the trip when it becomes the leader")
			leader.stop()
			Eventually(leaseHolder).
				WithArguments(ctx).
				WithTimeout(10 * time.Second).
				Should(And(Not(BeEmpty()), Not(Equal(firstLeader))))

			createFailedNode(ctx, "leader-breaker-3", xidReason)
			createFailedNode(ctx, "leader-no-breaker-1", nvlinkReason)
			Eventually(cordonedNode).
				WithArguments(ctx, "leader-no-breaker-1").
				Should(BeTrue(), "the new leader quarantines the node of a rule with no breaker")

			Consistently(func() []bool {
				return []bool{cordonedNode(ctx, "leader-breaker-2"), cordonedNode(ctx, "leader-breaker-3")}
			}).
				WithTimeout(2 * time.Second).
				Should(Equal([]bool{false, false}))
			Expect(quarantineReason(ctx, "leader-breaker-2")).To(BeEmpty(), "a refused quarantine writes no condition")
			Expect(quarantineReason(ctx, "leader-breaker-3")).To(BeEmpty())
		})
})
