package app_test

import (
	"context"
	"net/http"
	"strings"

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

// admissionReview is an AdmissionReview of the create of an IncidentReport with no spec, which the webhook refuses.
const admissionReview = `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"review-1",` +
	`"kind":{"group":"accelerator-health.node.x-k8s.io","version":"v1alpha1","kind":"IncidentReport"},` +
	`"resource":{"group":"accelerator-health.node.x-k8s.io","version":"v1alpha1","resource":"incidentreports"},` +
	`"operation":"CREATE","userInfo":{"username":"user"},"object":{}}}`

// webhookCode returns a function that sends admissionReview to the path of the webhook as an admin, and gives the code.
func webhookCode(ctx context.Context, testServer *apiservertesting.TestServer) func(Gomega) int {
	GinkgoHelper()

	config, err := testServer.ClientConfig(env, "apiserver-webhook-admin", "system:masters")
	Expect(err).NotTo(HaveOccurred())

	httpClient, err := rest.HTTPClientFor(config)
	Expect(err).NotTo(HaveOccurred())

	return func(g Gomega) int {
		body := strings.NewReader(admissionReview)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, config.Host+incidentwebhook.Path, body)
		g.Expect(err).NotTo(HaveOccurred())
		request.Header.Set("Content-Type", "application/json")

		response, err := httpClient.Do(request)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(response.Body.Close()).To(Succeed())

		return response.StatusCode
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

// The flag that turns on the webhook of the CRD mode: with no flag, the apiserver needs no right for the webhook.
var _ = Describe("The flag --incident-webhook-enabled of the apiserver", func() {
	DescribeTable("serves the webhook of the Incidents, after a SelfSubjectReview at the start, only with the flag",
		func(ctx SpecContext, flags []string, reviews int, code int) {
			before := createsOf(ctx, "selfsubjectreviews")
			full := startFullServer(ctx, apiservertesting.Options{}, flags...)

			Expect(createsOf(ctx, "selfsubjectreviews") - before).To(BeEquivalentTo(reviews))
			Eventually(ctx, webhookCode(ctx, full.server)).
				WithTimeout(eventuallyTimeout).
				Should(Equal(code), "the delegated authentication loads its CA after the start")
		},
		Entry("with no flag: no SelfSubjectReview and no handler", nil, 0, http.StatusNotFound),
		Entry("with the flag", []string{"--incident-webhook-enabled"}, 1, http.StatusOK),
	)
})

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

		userIncident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: "webhook-" + utilrand.String(5)}}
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

	It("refuses the create of an IncidentReport that fails the check of the database modes", func(ctx SpecContext) {
		node := newNode(ctx)

		spec, err := convert.IncidentReportSpec(node.Name, agent, nodeFailure(node.Name))
		Expect(err).NotTo(HaveOccurred())

		deviceStep := incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}
		spec.RecoveryLadder = append(spec.RecoveryLadder, deviceStep)

		report := &incidentv1alpha1.IncidentReport{
			ObjectMeta: metav1.ObjectMeta{Name: uuid.Must(uuid.NewV7()).String()},
			Spec:       spec,
		}

		err = env.Client.Create(ctx, report)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("has no device for a step on a device")))
	})
})
