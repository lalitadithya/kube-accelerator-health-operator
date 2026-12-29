package app_test

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// breakerPageSize is the number of Incidents of a page of the load of the circuit breakers.
const breakerPageSize = 500

// breakerRuleName is the rule of the breaker policy of the specs, whose breaker allows one quarantine.
const breakerRuleName = "nodes"

// The load of the circuit breakers at the start of a leader, which lists the Incidents of the database page by page.
var _ = Describe("The load of the circuit breakers from the Incidents of the apiserver in the MongoDB mode", func() {
	It("reads each page up to the last one, which has no continue token, and counts the quarantines of the last page",
		func(ctx SpecContext) {
			policy := createBreakerPolicy(ctx)
			rule := incidentv1alpha1.RuleName(policy.Name, breakerRuleName)
			poolNode := createPoolNode(ctx)
			label := map[string]string{"example.com/breaker-load": utilrand.String(6)}

			createPages(ctx, label)

			lastIncident := newIncident(fmt.Sprintf("breaker-page-%03d", breakerPageSize))
			lastIncident.Labels = label
			Expect(apiServerClient(incidentsAdmin).Create(ctx, lastIncident)).To(Succeed())

			quarantined := incidentv1alpha1.StageCondition(
				lastIncident,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Quarantined",
			)
			quarantineStatus := &incidentv1alpha1.IncidentStatus{
				Quarantine: &incidentv1alpha1.QuarantineStatus{
					ObservedGeneration: lastIncident.Generation,
					Policy:             policy.Name,
					Rule:               rule,
				},
				Conditions: []metav1.Condition{quarantined},
			}
			applyStatus(ctx, incidentsClient(incidentsAdmin), lastIncident, "quarantine", quarantineStatus)

			policies, err := pipelinepolicy.Load(ctx, env.Client)
			Expect(err).NotTo(HaveOccurred())

			breaker.Reset()
			DeferCleanup(breaker.Reset)

			loadCtx, cancel := context.WithTimeout(ctx, eventuallyTimeout)
			DeferCleanup(cancel)

			Expect(breaker.Load(loadCtx, breaker.Config{
				Policies:   policies,
				ConfigMaps: env.Clientset.CoreV1().ConfigMaps(metav1.NamespaceDefault),
				APIReader:  incidentsClient(incidentsAdmin),
				Cache:      startNodeCache(),
			})).To(Succeed())

			admitted, err := breaker.Admit(ctx, rule, poolNode)
			Expect(err).NotTo(HaveOccurred())
			Expect(admitted).To(BeFalse(), "the quarantine of the last page fills the one slot of the breaker")
		})
})

// createPages creates breakerPageSize Incidents with label in the database, one full page, and deletes them at the end.
func createPages(ctx context.Context, label map[string]string) {
	GinkgoHelper()

	writer := apiServerClient(incidentsAdmin)
	DeferCleanup(func(ctx SpecContext) {
		Expect(writer.DeleteAllOf(ctx, &incidentv1alpha1.Incident{}, client.MatchingLabels(label))).To(Succeed())
	})

	var creates errgroup.Group

	creates.SetLimit(16)

	for page := range breakerPageSize {
		incident := newIncident(fmt.Sprintf("breaker-page-%03d", page))
		incident.Labels = label

		creates.Go(func() error {
			return writer.Create(ctx, incident)
		})
	}

	Expect(creates.Wait()).To(Succeed())
}

// createBreakerPolicy creates a PipelinePolicy whose one rule allows one quarantine, and deletes it and its ConfigMap.
func createBreakerPolicy(ctx context.Context) *incidentv1alpha1.PipelinePolicy {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "breaker-load-" + utilrand.String(5)},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: breakerRuleName,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "false",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{
					Enabled: true,
					Cordon:  &incidentv1alpha1.Cordon{},
				},
				CircuitBreaker: &incidentv1alpha1.CircuitBreaker{
					Enabled:        true,
					MaxQuarantined: ptr.To(intstr.FromInt32(1)),
				},
			}},
		},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      policy.Name,
				Namespace: metav1.NamespaceDefault,
			},
		}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configMap))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// createPoolNode creates a Node, which each breaker pool of the specs has, and deletes it at the end.
func createPoolNode(ctx context.Context) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "breaker-pool-" + utilrand.String(5)}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})

	return node
}

// startNodeCache starts a cache of envtest for the Node informer of the load, and stops it at the end.
func startNodeCache() ctrlcache.Cache {
	GinkgoHelper()

	nodeCache, err := ctrlcache.New(env.Config, ctrlcache.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- nodeCache.Start(cacheCtx)
	}()

	DeferCleanup(func() {
		stop()
		Eventually(done).WithTimeout(time.Minute).Should(Receive(Not(HaveOccurred())))
	})

	return nodeCache
}
