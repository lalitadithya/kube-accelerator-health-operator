package app_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// accountToken creates a ServiceAccount in the namespace default, with the ClusterRole role when it is not empty, and
// returns a token of it.
func accountToken(ctx context.Context, role string) string {
	GinkgoHelper()

	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "scraper-" + utilrand.String(6),
		Namespace: metav1.NamespaceDefault}}
	Expect(env.Client.Create(ctx, account)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, account))).To(Succeed())
	})

	if role != "" {
		binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: account.Name},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: account.Name,
				Namespace: account.Namespace}}}
		Expect(env.Client.Create(ctx, binding)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
		})
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(account.Namespace).CreateToken(ctx, account.Name,
		&authenticationv1.TokenRequest{}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return request.Status.Token
}

// scrapeSecure reads /metrics of the replica over HTTPS with the token, or with no token for an empty token. The
// replica has a self-signed certificate. It returns the status code and the body.
func (r *replica) scrapeSecure(ctx context.Context, token string) (int, string) {
	GinkgoHelper()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("https://127.0.0.1:%d/metrics", r.metricsPort), nil)
	Expect(err).NotTo(HaveOccurred())

	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}

	// The certificate is self-signed: the spec checks the authentication and the authorization, not the certificate.
	httpClient := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}

	response, err := httpClient.Do(request)
	if err != nil {
		return 0, err.Error()
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	Expect(err).NotTo(HaveOccurred())

	return response.StatusCode, string(body)
}

// scrape reads /metrics of the replica over plain HTTP.
func (r *replica) scrape(ctx context.Context, g Gomega) string {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", r.metricsPort), nil)
	g.Expect(err).NotTo(HaveOccurred())

	response, err := http.DefaultClient.Do(request)
	g.Expect(err).NotTo(HaveOccurred())

	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(response.StatusCode).To(Equal(http.StatusOK), "GET /metrics: %s", body)

	return string(body)
}

// sampleOf returns the sum of the samples of the metric name in body whose labels contain each of labels, or -1 when
// no sample matches.
func sampleOf(body, name string, labels ...string) float64 {
	sum, found := 0.0, false

	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}

		matches := true
		for _, label := range labels {
			matches = matches && strings.Contains(line, label)
		}

		fields := strings.Fields(line)

		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if !matches || err != nil {
			continue
		}

		sum, found = sum+value, true
	}

	if !found {
		return -1
	}

	return sum
}

// The metrics endpoint of a controller is secure by default, as in the scaffold of kubebuilder. Prometheus reads it
// with the token of its service account, which needs get on the non-resource URL /metrics.
var _ = Describe("The metrics of a controller", func() {
	It("need a token with the right to get /metrics, and have the metrics of the controller, of its client and of "+
		"the Incidents", func(ctx SpecContext) {
		reader := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "metrics-reader-" + utilrand.String(6)},
			Rules: []rbacv1.PolicyRule{{NonResourceURLs: []string{"/metrics"}, Verbs: []string{"get"}}}}
		Expect(env.Client.Create(ctx, reader)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, reader))).To(Succeed())
		})

		// An Incident with an open failure of a Node that exists stays: the TTL controller reports it.
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "metrics-node-" + utilrand.String(6)}}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
		})

		opened := metav1.NewTime(time.Now().Add(-time.Hour))
		open := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node.Name},
			Spec: v1alpha1.IncidentSpec{NodeUID: node.UID, Incidents: []v1alpha1.IncidentEntry{{
				Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, LastTransitionTime: &opened}}}}
		Expect(env.Client.Create(ctx, open)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, open))).To(Succeed())
		})

		r := startReplica("--controller=ttl", "--leader-elect=false", "--metrics-secure=true")
		expectDeletedByTTL(ctx, "metrics-gone-node")

		code, _ := r.scrapeSecure(ctx, "")
		Expect(code).To(Equal(http.StatusUnauthorized))

		code, _ = r.scrapeSecure(ctx, accountToken(ctx, ""))
		Expect(code).To(Equal(http.StatusForbidden))

		token := accountToken(ctx, reader.Name)

		Eventually(func(g Gomega) {
			code, body := r.scrapeSecure(ctx, token)
			g.Expect(code).To(Equal(http.StatusOK))

			for _, sample := range [][]string{
				{"controller_runtime_reconcile_total", `controller="incident-ttl"`},
				{"rest_client_requests_total"},
				{"rest_client_request_duration_seconds_count"},
				{"rest_client_rate_limiter_duration_seconds_count"},
				{"accelerator_health_ttl_incident_deletions_total", `rule="node_gone"`},
				{"accelerator_health_incident_open_failures", `type="NodeFailed"`},
			} {
				g.Expect(sampleOf(body, sample[0], sample[1:]...)).To(BeNumerically(">=", 1), "%v", sample)
			}

			g.Expect(sampleOf(body, "accelerator_health_incident_open_failure_oldest_age_seconds",
				`type="NodeFailed"`)).To(BeNumerically(">=", time.Hour.Seconds()))
		}).Should(Succeed())
	})
})

// The quarantine controller runs the code of two packages that the apiserver also uses: the rule sets and the circuit
// breakers. Such a package registers no metrics, so the controller-manager adds them to the registry of its /metrics.
// The quarantine section names no rule set, so the stage counts no match of a rule set. The cleanups run in the reverse
// order: the controller lifts the quarantine of the Incident before the replica stops.
var _ = Describe("The metrics of the quarantine controller", func() {
	It("have the families of the controller, of the stage, of the rule sets and of the circuit breakers",
		func(ctx SpecContext) {
			policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "metrics-" + utilrand.String(6)},
				Spec: v1alpha1.PipelinePolicySpec{
					Rules: []v1alpha1.PipelineRule{{Name: "node-failures",
						Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
							Expression: "incident.type == 'NodeFailed'"}}},
						Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}},
					CircuitBreakers: []v1alpha1.CircuitBreaker{{Name: "nodes",
						MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(100))}},
				}}
			Expect(env.Client.Create(ctx, policy)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
					Name: breaker.ConfigMapName(policy.Name, "nodes"), Namespace: leaseNamespace}}))).To(Succeed())
			})

			r := startReplica("--controller=quarantine", "--leader-elect=false",
				"--leader-elect-resource-namespace="+leaseNamespace)

			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "metrics-node-" + utilrand.String(6)}}
			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
			})

			opened := metav1.NewTime(time.Now().Add(-time.Minute))
			incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node.Name},
				Spec: v1alpha1.IncidentSpec{NodeUID: node.UID, Incidents: []v1alpha1.IncidentEntry{{
					Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, LastTransitionTime: &opened}}}}
			Expect(env.Client.Create(ctx, incident)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident))
				}).WithContext(ctx).Should(BeTrue())
			})

			ruleSet := `rule_set="` + v1alpha1.RuleSetName(policy.Name, "node-failures") + `"`
			breakerLabels := []string{`policy="` + policy.Name + `"`, `breaker="nodes"`}

			Eventually(func(g Gomega) {
				body := r.scrape(ctx, g)

				for _, sample := range [][]string{
					{"controller_runtime_reconcile_total", `controller="quarantine"`},
					{"workqueue_adds_total", `name="quarantine"`},
					{"rest_client_request_duration_seconds_count"},
					{"rest_client_rate_limiter_duration_seconds_count"},
					{"accelerator_health_stage_transitions_total", `stage="quarantine"`, `condition="Quarantined"`,
						`status="True"`},
					{"accelerator_health_stage_start_delay_seconds_count", `stage="quarantine"`},
					{"accelerator_health_quarantine_cordons_applied_total"},
					append([]string{"accelerator_health_quarantine_breaker_state", `state="CLOSED"`}, breakerLabels...),
					append([]string{"accelerator_health_quarantine_breaker_check_duration_seconds_count"},
						breakerLabels...),
				} {
					g.Expect(sampleOf(body, sample[0], sample[1:]...)).To(BeNumerically(">=", 1), "%v", sample)
				}

				// The counter of the errors of each rule set starts at 0.
				g.Expect(sampleOf(body, "accelerator_health_rule_set_errors_total", ruleSet)).To(BeZero())
				// The bound of 100 nodes is above the size of the fleet, so the size gives the threshold.
				g.Expect(sampleOf(body, "accelerator_health_quarantine_breaker_threshold_nodes",
					append(breakerLabels, `bound="fleetSize"`)...)).To(BeNumerically(">=", 1))
				g.Expect(sampleOf(body, "accelerator_health_quarantine_breaker_utilization", breakerLabels...)).
					To(BeNumerically(">=", 0))
			}).Should(Succeed())
		})
})
