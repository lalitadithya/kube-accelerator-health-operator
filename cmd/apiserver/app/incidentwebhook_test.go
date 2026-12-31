package app_test

import (
	"context"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentwebhook"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// webhookConfiguration returns the ValidatingWebhookConfiguration of the chart, with the URL of the test server.
func webhookConfiguration(testServer *apiservertesting.TestServer) *admissionregistrationv1.ValidatingWebhookConfiguration {
	group := []string{incidentv1alpha1.GroupVersion.Group}
	version := []string{incidentv1alpha1.GroupVersion.Version}

	return &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "incidents-" + utilrand.String(5)},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name: "incidents.accelerator-health.node.x-k8s.io",
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				URL:      ptr.To(testServer.URL + incidentwebhook.Path),
				CABundle: testServer.CA,
			},
			Rules: []admissionregistrationv1.RuleWithOperations{
				{
					Operations: []admissionregistrationv1.OperationType{
						admissionregistrationv1.Create,
						admissionregistrationv1.Update,
					},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   group,
						APIVersions: version,
						Resources:   []string{"incidents"},
						Scope:       ptr.To(admissionregistrationv1.ClusterScope),
					},
				},
				{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
					Rule: admissionregistrationv1.Rule{
						APIGroups:   group,
						APIVersions: version,
						Resources:   []string{"incidentreports"},
						Scope:       ptr.To(admissionregistrationv1.ClusterScope),
					},
				},
			},
			MatchConditions: []admissionregistrationv1.MatchCondition{{
				Name:       "create-or-spec-change",
				Expression: "request.operation == 'CREATE' || object.spec != oldObject.spec",
			}},
			FailurePolicy:           ptr.To(admissionregistrationv1.Fail),
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
			AdmissionReviewVersions: []string{"v1"},
		}},
	}
}

// impersonatedClient returns a client of envtest that impersonates the user in the group system:masters.
func impersonatedClient(user string) client.Client {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{"system:masters"}}

	impersonated, err := client.New(config, client.Options{Scheme: kubeclient.NewScheme(false)})
	Expect(err).NotTo(HaveOccurred())

	return impersonated
}

// The webhook of the CRD mode, which the kube-apiserver of envtest calls as it calls the webhook of the chart.
var _ = Describe("The webhook of the Incidents and the IncidentReports in the CRD mode", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(
			ctx,
			apiservertesting.Options{},
			"--incident-controller-service-account="+metav1.NamespaceDefault+":"+incidentControllerAccount,
			"--incident-webhook-enabled",
		)

		configuration := webhookConfiguration(full.server)
		Expect(env.Client.Create(ctx, configuration)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configuration))).To(Succeed())
		})

		userName := "webhook-" + utilrand.String(5)
		userIncident := &incidentv1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: userName},
			Spec:       incidentv1alpha1.IncidentSpec{NodeMeta: &incidentv1alpha1.NodeMeta{Name: userName, UID: "node-uid"}},
		}
		webhookActive := func() error {
			return env.Client.Create(ctx, userIncident.DeepCopy(), client.DryRunAll)
		}

		Eventually(ctx, webhookActive).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(MatchError(ContainSubstring("only the API server creates an Incident")))
	})

	It("takes the writes of the incident service, refuses a change of an impact by a user, and lets a user change "+
		"spec.responsePaused",
		func(ctx SpecContext) {
			node := newNode(ctx)
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
			Expect(openImpacts(ctx, node.Name)).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))

			incident := &incidentv1alpha1.Incident{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, incident)).To(Succeed())

			resolved := incident.DeepCopy()
			for i := range resolved.Spec.Incidents {
				for j := range resolved.Spec.Incidents[i].Impact {
					resolved.Spec.Incidents[i].Impact[j].Resolved = true
				}
			}

			err := env.Client.Update(ctx, resolved)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("a user changes only responsePaused")))

			pausePatch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"responsePaused":true}}`))
			Expect(env.Client.Patch(ctx, incident.DeepCopy(), pausePatch)).To(Succeed())
		},
	)

	It("takes the user of --incident-controller-service-account as the incident controller, which does not change "+
		"spec.responsePaused",
		func(ctx SpecContext) {
			node := newNode(ctx)
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

			controllerUser := "system:serviceaccount:" + metav1.NamespaceDefault + ":" + incidentControllerAccount
			incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}
			pausePatch := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"responsePaused":true}}`))

			err := impersonatedClient(controllerUser).Patch(ctx, incident, pausePatch)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("the incident controller only adds copies with its agent")))
		},
	)

	It("refuses the create of an IncidentReport whose name is a UUID of version 4, and takes the same report with a "+
		"UUIDv7 name",
		func(ctx SpecContext) {
			node := newNode(ctx)

			spec, err := convert.IncidentReportSpec(node.Name, agent, nodeFailure(node.Name))
			Expect(err).NotTo(HaveOccurred())

			report := &incidentv1alpha1.IncidentReport{
				ObjectMeta: metav1.ObjectMeta{Name: uuid.Must(uuid.NewRandom()).String()},
				Spec:       spec,
			}

			err = env.Client.Create(ctx, report.DeepCopy())
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("must be a UUIDv7")))

			report.Name = uuid.Must(uuid.NewV7()).String()
			Expect(env.Client.Create(ctx, report)).To(Succeed())
		},
	)

})
