package breaker

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestBreaker(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Circuit Breaker Suite")
}

// configMapNamespace is the namespace of the ConfigMaps of the breakers, the namespace of the quarantine controller.
const configMapNamespace = "quarantine-test"

var env *testenv.Environment

var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	Expect(env.Client.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: configMapNamespace}})).
		To(Succeed())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// A breaker counts every node and every Incident of the cluster, so each spec starts with neither, and deletes what it
// creates.
var _ = BeforeEach(func(ctx SpecContext) {
	Eventually(func(g Gomega) {
		nodes := &corev1.NodeList{}
		g.Expect(env.Client.List(ctx, nodes)).To(Succeed())
		g.Expect(nodes.Items).To(BeEmpty())

		incidents := &v1alpha1.IncidentList{}
		g.Expect(env.Client.List(ctx, incidents)).To(Succeed())
		g.Expect(incidents.Items).To(BeEmpty())
	}).WithContext(ctx).Should(Succeed())
})

var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// createNodes creates count nodes, and deletes them after the spec. It returns their names.
func createNodes(ctx context.Context, count int) []string {
	names := make([]string, 0, count)

	for range count {
		names = append(names, createNode(ctx, uniqueName("node")))
	}

	return names
}

// createNode creates the node name, and deletes it after the spec.
func createNode(ctx context.Context, name string) string {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}

	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})

	return name
}

// createIncident creates an Incident whose condition Quarantined has status and reason, as the quarantine stage records
// them, and deletes it after the spec.
func createIncident(ctx context.Context, status metav1.ConditionStatus, reason string) {
	incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("incident")}}

	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	meta.SetStatusCondition(&incident.Status.Conditions, metav1.Condition{
		Type:    v1alpha1.ConditionQuarantined,
		Status:  status,
		Reason:  reason,
		Message: "Set by the test",
	})
	Expect(env.Client.Status().Update(ctx, incident)).To(Succeed())
}

// createQuarantinedIncidents creates count Incidents whose quarantine holds their node.
func createQuarantinedIncidents(ctx context.Context, count int) {
	for range count {
		createIncident(ctx, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	}
}

// newClient returns the Client of the breakers of the specs. The client of the API server takes the place of the cache
// of the manager, so a breaker reads what a spec wrote at once.
func newClient() *Client {
	return NewClient(env.Client, env.Clientset)
}

// newBreaker creates a breaker of cfg, with its own ConfigMap, which it deletes after the spec. The Client of cfg is
// newClient when it is not set.
func newBreaker(ctx context.Context, cfg Config) *SlidingWindowBreaker {
	if cfg.K8sClient == nil {
		cfg.K8sClient = newClient()
	}

	if cfg.ConfigMapName == "" {
		cfg.ConfigMapName = uniqueName("circuit-breaker")
	}

	cfg.ConfigMapNamespace = configMapNamespace
	deleteConfigMapAfterSpec(cfg.ConfigMapName)

	b, err := NewSlidingWindowBreaker(ctx, cfg)
	Expect(err).NotTo(HaveOccurred())

	return b
}

// newTestBreaker creates totalNodes nodes, and a breaker with the bound tripPercentage in window (newTestBreaker of
// NVSentinel). When initialState is set, the ConfigMap of the breaker has that state before the breaker starts.
func newTestBreaker(ctx context.Context, totalNodes int, tripPercentage float64, window time.Duration,
	initialState State) *SlidingWindowBreaker {
	createNodes(ctx, totalNodes)

	configMapName := uniqueName("circuit-breaker")

	if initialState != "" {
		deleteConfigMapAfterSpec(configMapName)
		Expect(newClient().EnsureCircuitBreakerConfigMap(ctx, configMapName, configMapNamespace, initialState)).
			To(Succeed())
	}

	return newBreaker(ctx, Config{
		Window:         window,
		TripPercentage: tripPercentage,
		ConfigMapName:  configMapName,
	})
}

// newStandingBoundBreaker creates one node, cordonedNodes Incidents whose quarantine holds, and a breaker whose only
// bounds are the standing bounds (newStandingBoundBreaker of NVSentinel), so that only they can trip it.
func newStandingBoundBreaker(ctx context.Context, maxCordonedNodes int, maxCordonedPercentage float64,
	cordonedNodes int) *SlidingWindowBreaker {
	createNodes(ctx, 1)
	createQuarantinedIncidents(ctx, cordonedNodes)

	return newBreaker(ctx, Config{
		Window:                    time.Minute,
		TripMaxCordonedNodes:      maxCordonedNodes,
		TripMaxCordonedPercentage: maxCordonedPercentage,
	})
}

// newNoNodeBreaker creates a breaker in a cluster with no node (newNoGPUNodeBreaker of NVSentinel, whose breaker counts
// only the nodes with its GPU label).
func newNoNodeBreaker(ctx context.Context, k8sClient *Client) *SlidingWindowBreaker {
	return newBreaker(ctx, Config{
		Window:         time.Minute,
		TripPercentage: 50,
		K8sClient:      k8sClient,
	})
}

func deleteConfigMapAfterSpec(name string) {
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: configMapNamespace,
		}}))).To(Succeed())
	})
}

// currentState returns the state of the breaker (CurrentState of the breaker of NVSentinel).
func currentState(b *SlidingWindowBreaker) State {
	b.mu.RLock()
	defer b.mu.RUnlock()

	return b.state
}

// storedState returns the state of the breaker in its ConfigMap.
func storedState(ctx context.Context, b *SlidingWindowBreaker) State {
	state, err := b.cfg.K8sClient.ReadCircuitBreakerState(ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace)
	Expect(err).NotTo(HaveOccurred())

	return state
}

// expectTripped checks that the breaker trips, and that it keeps the state TRIPPED in its ConfigMap.
func expectTripped(ctx context.Context, b *SlidingWindowBreaker) {
	tripped, err := b.IsTripped(ctx)
	Expect(err).NotTo(HaveOccurred())
	Expect(tripped).To(BeTrue())
	Expect(currentState(b)).To(Equal(StateTripped))
	Expect(storedState(ctx, b)).To(Equal(StateTripped))
}

// expectClosed checks that the breaker does not trip, and that it stays CLOSED.
func expectClosed(ctx context.Context, b *SlidingWindowBreaker) {
	tripped, err := b.IsTripped(ctx)
	Expect(err).NotTo(HaveOccurred())
	Expect(tripped).To(BeFalse())
	Expect(currentState(b)).To(Equal(StateClosed))
	Expect(storedState(ctx, b)).To(Equal(StateClosed))
}

// readerWithout returns a client of the API server whose scheme has only the types that register adds: a cache that
// cannot serve the other types, whose reads fail.
func readerWithout(register func(*runtime.Scheme) error) client.Reader {
	scheme := runtime.NewScheme()
	Expect(register(scheme)).To(Succeed())

	reader, err := client.New(env.Config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	return reader
}

// incidentBlindReader counts the nodes, and fails to list the Incidents.
func incidentBlindReader() client.Reader {
	return readerWithout(clientgoscheme.AddToScheme)
}

// nodeBlindReader fails to list the nodes.
func nodeBlindReader() client.Reader {
	return readerWithout(v1alpha1.AddToScheme)
}

// nodeListOnlyReader counts the nodes, and fails to read one node.
func nodeListOnlyReader() client.Reader {
	return readerWithout(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(corev1.SchemeGroupVersion, &corev1.NodeList{})
		metav1.AddToGroupVersion(scheme, corev1.SchemeGroupVersion)

		return nil
	})
}
