package app_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// deviceFailure is a critical failure of a GPU of the node, as a health check reports it.
func deviceFailure(node string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "GPU",
			Identifier: &incidentv1.Impact_Id{Id: "gpu-0"}, Node: node},
		Agent:  "health-check",
		Reason: "GpuDoubleBitEccError",
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
		},
	}
}

// setState writes the state to the ConfigMap of a breaker in the namespace default, as the quarantine stage does.
func setState(ctx context.Context, name string, state breaker.State) {
	GinkgoHelper()

	configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}

	err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)
	if client.IgnoreNotFound(err) != nil {
		Expect(err).NotTo(HaveOccurred())
	}

	configMap.Data = map[string]string{breaker.StatusKey: string(state)}

	if err != nil {
		Expect(env.Client.Create(ctx, configMap)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configMap))).To(Succeed())
		})

		return
	}

	Expect(env.Client.Update(ctx, configMap)).To(Succeed())
}

// The safeguards of a whole apiserver, with a policy of the device failures whose breaker starts TRIPPED.
var _ = Describe("The safeguards of the incident gRPC API of the apiserver", Ordered, func() {
	var (
		full      *fullServer
		configMap string
	)

	BeforeAll(func(ctx SpecContext) {
		policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "gpus-" + utilrand.String(6)},
			Spec: v1alpha1.PipelinePolicySpec{
				Rules: []v1alpha1.PipelineRule{{Name: "device-failures",
					Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
						Expression: "incident.type == 'DeviceFailed'"}}},
					Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}},
				CircuitBreakers: []v1alpha1.CircuitBreaker{{Name: "nodes",
					MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}},
			}}
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		})

		configMap = breaker.ConfigMapName(policy.Name, "nodes")
		setState(ctx, configMap, breaker.StateTripped)

		full = startFullServer(ctx, apiservertesting.Options{})

		admin, err := full.server.ClientConfig(env, "apiserver-safeguards-admin", "system:masters")
		Expect(err).NotTo(HaveOccurred())

		Eventually(ctx, func() string {
			_, body := tryGet(ctx, admin, "/readyz?verbose", "")

			return string(body)
		}).Should(ContainSubstring("[+]circuit-breakers ok"))
	})

	It("drops an incident that no rule can select: no Incident, and its report", func(ctx SpecContext) {
		node := newNode(ctx)
		degraded := nodeFailure(node.Name)
		degraded.Status = incidentv1.IncidentStatus_WARNING

		Expect(full.report(ctx, degraded)).To(Succeed())

		expectNoIncident(ctx, node.Name)
		Expect(reportsOf(ctx, env.Client, degraded)).To(HaveLen(1))
	})

	It("drops an incident while the breaker of its policy is TRIPPED, and writes it after a reset",
		func(ctx SpecContext) {
			node := newNode(ctx)

			Expect(full.report(ctx, deviceFailure(node.Name))).To(Succeed())
			expectNoIncident(ctx, node.Name)

			setState(ctx, configMap, breaker.StateClosed)
			Eventually(ctx, func(g Gomega) {
				g.Expect(full.report(ctx, deviceFailure(node.Name))).To(Succeed())
				g.Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, &v1alpha1.Incident{})).To(Succeed())
			}).Should(Succeed())
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf("GpuDoubleBitEccError"))
		})

	It("drops an INFO incident and a dry-run incident, which the suite policy selects: no Incident, and their reports",
		func(ctx SpecContext) {
			node := newNode(ctx)
			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO
			dryRun := nodeFailure(node.Name)
			dryRun.DryRun = true

			for _, incident := range []*incidentv1.Incident{info, dryRun} {
				Expect(full.report(ctx, incident)).To(Succeed())
				Expect(reportsOf(ctx, env.Client, incident)).To(HaveLen(1))
			}

			expectNoIncident(ctx, node.Name)
		})

	It("keeps a node failure, which the suite policy selects", func(ctx SpecContext) {
		node := newNode(ctx)

		Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())
		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf("DeviceFellOffBus"))
	})
})
