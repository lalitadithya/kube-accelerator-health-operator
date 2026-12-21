package app_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// deviceFailure is a critical failure of a GPU of the node of the call, as a health check reports it.
func deviceFailure() *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: []*incidentv1.Impact{{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
			Identifier: &incidentv1.Impact_Id{Id: "GPU-0"}}},
		Reason: "GpuDoubleBitEccError",
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
		},
	}
}

// The skips of a whole apiserver, with a policy of the device failures.
var _ = Describe("The skips of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "gpus-" + utilrand.String(6)},
			Spec: v1alpha1.PipelinePolicySpec{
				Rules: []v1alpha1.PipelineRule{{Name: "device-failures",
					Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
						Expression: "incident.type == 'DeviceFailed'"}}},
					Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}},
			}}
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		})

		full = startFullServer(ctx, apiservertesting.Options{})
	})

	It("drops an incident that no rule can select: no Incident, and its report", func(ctx SpecContext) {
		node := newNode(ctx)
		degraded := nodeFailure(node.Name)
		degraded.Status = incidentv1.IncidentStatus_WARNING

		Expect(full.report(ctx, node.Name, degraded)).To(Succeed())

		expectNoIncident(ctx, node.Name)
		Expect(reportsOf(ctx, env.Client, node.Name, degraded)).To(HaveLen(1))
	})

	It("keeps a device failure, which the suite policy selects, with the device as the entity of its impact",
		func(ctx SpecContext) {
			node := newNode(ctx)

			Expect(full.report(ctx, node.Name, deviceFailure())).To(Succeed())
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent + "/GpuDoubleBitEccError"))
			Expect(entryOf(getIncident(ctx, env.Client, node.Name), v1alpha1.IncidentTypeDeviceFailed).Impact).To(
				ConsistOf(HaveField("Entity", "gpu/GPU-0")))
		})

	It("drops an INFO incident and a dry-run incident, which the suite policy selects: no Incident, and their reports",
		func(ctx SpecContext) {
			node := newNode(ctx)
			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO
			dryRun := nodeFailure(node.Name)
			dryRun.DryRun = true

			for _, incident := range []*incidentv1.Incident{info, dryRun} {
				Expect(full.report(ctx, node.Name, incident)).To(Succeed())
				Expect(reportsOf(ctx, env.Client, node.Name, incident)).To(HaveLen(1))
			}

			expectNoIncident(ctx, node.Name)
		})

	It("keeps a node failure, which the suite policy selects", func(ctx SpecContext) {
		node := newNode(ctx)

		Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent + "/DeviceFellOffBus"))
	})
})
