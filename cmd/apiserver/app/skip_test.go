package app_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// The skips of a whole apiserver, with a policy of the device entries.
var _ = Describe("The skips of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		policy := &incidentv1alpha1.PipelinePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "gpus-" + utilrand.String(6)},
			Spec: incidentv1alpha1.PipelinePolicySpec{
				Rules: []incidentv1alpha1.PipelineRule{{
					Name: "device-failures",
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{
							Kind:       incidentv1alpha1.RuleKindIncident,
							Expression: "incident.type == 'DeviceFailed'",
						}},
					},
					Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
				}},
			},
		}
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
})
