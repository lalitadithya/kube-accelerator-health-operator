package controller

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The field managers of the other stages, as their controllers name them.
const (
	// remediationStage is the field manager of the remediation stage.
	remediationStage = "remediation"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
)

// holdFinalizer is a finalizer of another owner, which keeps a deleted Incident.
const holdFinalizer = "example.com/hold"

// nameCounter numbers the names of the objects of the specs.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// incidentMatch matches the entries for which every expression is true.
func incidentMatch(expressions ...string) incidentv1alpha1.Match {
	rules := make([]incidentv1alpha1.Rule, 0, len(expressions))
	for _, expression := range expressions {
		rules = append(rules, incidentv1alpha1.Rule{Kind: incidentv1alpha1.RuleKindIncident, Expression: expression})
	}

	return incidentv1alpha1.Match{All: rules}
}

// matchAll matches every entry.
func matchAll() incidentv1alpha1.Match {
	return incidentMatch("true")
}

// pipelinePolicy returns a PipelinePolicy with the name and the rules.
func pipelinePolicy(name string, rules ...incidentv1alpha1.PipelineRule) *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
}

// sectionRule returns a rule with an enabled quarantine section: the cordon, the taint and the label of section.
func sectionRule(
	name string,
	match incidentv1alpha1.Match,
	section incidentv1alpha1.QuarantineSection,
) incidentv1alpha1.PipelineRule {
	section.Enabled = true

	return incidentv1alpha1.PipelineRule{
		Name:       name,
		Match:      match,
		Quarantine: &section,
	}
}

// cordonRule returns a rule that cordons the node of an entry of match.
func cordonRule(name string, match incidentv1alpha1.Match) incidentv1alpha1.PipelineRule {
	return sectionRule(name, match, incidentv1alpha1.QuarantineSection{Cordon: &incidentv1alpha1.Cordon{}})
}

// taintRule returns a rule that taints the node of an entry of match.
func taintRule(
	name string,
	match incidentv1alpha1.Match,
	key string,
	value string,
	effect corev1.TaintEffect,
) incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Taint: &corev1.Taint{
			Key:    key,
			Value:  value,
			Effect: effect,
		},
	}

	return sectionRule(name, match, section)
}

// labelRule returns a rule that labels the node of an entry of match.
func labelRule(name string, match incidentv1alpha1.Match, key, value string) incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Label: &incidentv1alpha1.QuarantineLabel{Key: key, Value: value},
	}

	return sectionRule(name, match, section)
}

// optOutRule returns a rule whose quarantine section has enabled false, which keeps its entries out of the quarantine.
func optOutRule(name string, match incidentv1alpha1.Match) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:       name,
		Match:      match,
		Quarantine: &incidentv1alpha1.QuarantineSection{},
	}
}

// createPolicies creates the policies of a spec, which the stage reads when it starts.
func createPolicies(ctx context.Context, policies ...client.Object) {
	GinkgoHelper()

	for _, policy := range policies {
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
		DeferCleanup(deleteObject, policy)
	}
}

// quarantineStage is the quarantine controller of a spec, as the controller-manager builds it.
type quarantineStage struct {
	*Reconciler
	// informers is the cache of the manager of the stage.
	informers ctrlcache.Cache
	// nodePatches counts the patches of the Nodes that the stage sends.
	nodePatches *atomic.Int32
}

// nodePatchCounter counts the patches of the Nodes that pass its transport.
type nodePatchCounter struct {
	// next sends each request.
	next http.RoundTripper
	// patches counts the patches of the Nodes.
	patches *atomic.Int32
}

// RoundTrip counts a patch of a Node, and sends the request.
func (c *nodePatchCounter) RoundTrip(request *http.Request) (*http.Response, error) {
	nodePatch := request.Method == http.MethodPatch && strings.HasPrefix(request.URL.Path, "/api/v1/nodes/")
	if nodePatch {
		c.patches.Add(1)
	}

	return c.next.RoundTrip(request)
}

// splitReader reads the Nodes with nodes, and any other object with incidents.
type splitReader struct {
	// incidents reads the objects that are not Nodes.
	incidents client.Reader
	// nodes reads the Nodes.
	nodes client.Reader
}

// Get reads a Node with nodes, and any other object with incidents.
func (r splitReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Node); ok {
		return r.nodes.Get(ctx, key, obj, opts...)
	}

	return r.incidents.Get(ctx, key, obj, opts...)
}

// List lists the Nodes with nodes, and any other kind with incidents.
func (r splitReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.NodeList); ok {
		return r.nodes.List(ctx, list, opts...)
	}

	return r.incidents.List(ctx, list, opts...)
}

// startStage starts the stage with the policies and their circuit breakers, as the controller does at its start.
func startStage(ctx context.Context) *quarantineStage {
	GinkgoHelper()

	return startStageWith(ctx, nil)
}

// startStageWith starts the stage that reads the Nodes with nodeInformers, as a new process does; nil is its cache.
func startStageWith(ctx context.Context, nodeInformers client.Reader) *quarantineStage {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	stageInformers := startCache(ctx, healthcache.Options(policies, nil, nil, nil))
	if nodeInformers == nil {
		nodeInformers = stageInformers
	}

	breaker.Reset()
	Expect(breaker.Load(ctx, breakerConfig(policies, stageInformers))).To(Succeed())

	nodePatches := &atomic.Int32{}
	nodesConfig := rest.CopyConfig(env.Config)
	nodesConfig.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return &nodePatchCounter{
			next:    next,
			patches: nodePatches,
		}
	})

	nodesClient, err := kubernetes.NewForConfig(nodesConfig)
	Expect(err).NotTo(HaveOccurred())

	reader := splitReader{incidents: stageInformers, nodes: nodeInformers}
	reconciler := NewReconciler(cachedClient(reader), nodesClient.CoreV1().Nodes(), policies)

	return &quarantineStage{
		Reconciler:  reconciler,
		informers:   stageInformers,
		nodePatches: nodePatches,
	}
}

// breakerConfig returns the input of the load of the breakers of policies, which counts the Nodes of cache.
func breakerConfig(policies *pipelinepolicy.Policies, cache ctrlcache.Cache) breaker.Config {
	return breaker.Config{
		Policies:   policies,
		ConfigMaps: env.Clientset.CoreV1().ConfigMaps(breakerNamespace),
		APIReader:  env.Client,
		Cache:      cache,
	}
}

// startCache starts a cache with options, waits until it has the Nodes and the Incidents, and stops it after the spec.
func startCache(ctx context.Context, options ctrlcache.Options) ctrlcache.Cache {
	GinkgoHelper()

	started, err := ctrlcache.New(env.Config, withScheme(options))
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- started.Start(cacheCtx)
	}()

	DeferCleanup(func() {
		stop()
		Eventually(done).
			WithTimeout(30 * time.Second).
			Should(Receive(Not(HaveOccurred())))
	})

	Expect(started.WaitForCacheSync(cacheCtx)).To(BeTrue())
	syncCache(ctx, started)

	return started
}

// cachedClient returns a client that reads from reader, as the client of a manager does, and writes to the API server.
func cachedClient(reader client.Reader) client.Client {
	GinkgoHelper()

	kubeClient, err := client.New(env.Config, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: reader},
	})
	Expect(err).NotTo(HaveOccurred())

	return kubeClient
}

// newStage creates the policies, and starts the stage with them.
func newStage(ctx context.Context, policies ...client.Object) *quarantineStage {
	GinkgoHelper()

	createPolicies(ctx, policies...)

	return startStage(ctx)
}

// pass runs one pass of the stage for the Incident name, after the cache has the objects of the API server.
func (s *quarantineStage) pass(ctx context.Context, name string) (reconcile.Result, error) {
	GinkgoHelper()

	s.syncInformers(ctx)

	return s.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
}

// syncInformers waits until the cache of the stage holds the Nodes and the Incidents of the API server.
func (s *quarantineStage) syncInformers(ctx context.Context) {
	GinkgoHelper()

	syncCache(ctx, s.informers)
}

// mustPass runs one pass that succeeds.
func (s *quarantineStage) mustPass(ctx context.Context, name string) {
	GinkgoHelper()

	_, err := s.pass(ctx, name)
	Expect(err).NotTo(HaveOccurred())
}

// settle runs passes until a pass changes neither the Incident nor the Node, as the controller does until it is idle.
func (s *quarantineStage) settle(ctx context.Context, name string) {
	GinkgoHelper()

	for range 10 {
		before := objectVersions(ctx, name)

		result, err := s.pass(ctx, name)
		Expect(err).NotTo(HaveOccurred())

		if result.IsZero() && objectVersions(ctx, name) == before {
			return
		}
	}

	Fail("the stage changed the Incident or the Node in each of 10 passes")
}

// objectVersions returns the resource versions of the Incident and of the Node with the name.
func objectVersions(ctx context.Context, name string) string {
	GinkgoHelper()

	var versions string

	for _, obj := range []client.Object{&incidentv1alpha1.Incident{}, &corev1.Node{}} {
		err := env.Client.Get(ctx, client.ObjectKey{Name: name}, obj)
		Expect(client.IgnoreNotFound(err)).To(Succeed())

		versions += "/" + obj.GetResourceVersion()
	}

	return versions
}

// syncCache waits until reader holds the Nodes and the Incidents of the API server.
func syncCache(ctx context.Context, reader client.Reader) {
	GinkgoHelper()

	for _, list := range []client.ObjectList{&corev1.NodeList{}, &incidentv1alpha1.IncidentList{}} {
		Eventually(func(g Gomega) {
			g.Expect(listVersions(ctx, g, reader, list)).To(Equal(listVersions(ctx, g, env.Client, list)))
		}).Should(Succeed())
	}
}

// listVersions returns the resource versions of the objects of list in reader, by name.
func listVersions(ctx context.Context, g Gomega, reader client.Reader, list client.ObjectList) map[string]string {
	list, ok := list.DeepCopyObject().(client.ObjectList)
	g.Expect(ok).To(BeTrue())
	g.Expect(reader.List(ctx, list)).To(Succeed())

	versions := map[string]string{}

	g.Expect(meta.EachListItem(list, func(item runtime.Object) error {
		obj, ok := item.(client.Object)
		if !ok {
			return fmt.Errorf("%T is not a client.Object", item)
		}

		versions[obj.GetName()] = obj.GetResourceVersion()

		return nil
	})).To(Succeed())

	return versions
}

// runController runs the controller with workers, the clients of config and the load of the breakers in a manager.
func runController(config *rest.Config, workers int) (stop func()) {
	GinkgoHelper()

	ctx, cancel := context.WithCancel(context.Background())

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = withScheme(healthcache.Options(policies, nil, nil, nil))
	options.Controller.MaxConcurrentReconciles = workers

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())
	Expect(incidentlock.WakeOnCache(ctx, mgr.GetCache())).To(Succeed())

	kubeClient, err := client.New(config, client.Options{
		Scheme: env.Scheme,
		Mapper: mgr.GetRESTMapper(),
		Cache:  &client.CacheOptions{Reader: mgr.GetCache()},
	})
	Expect(err).NotTo(HaveOccurred())

	apiReader, err := client.New(config, client.Options{
		Scheme: env.Scheme,
		Mapper: mgr.GetRESTMapper(),
	})
	Expect(err).NotTo(HaveOccurred())

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	breaker.Reset()

	loader := &breaker.Loader{
		Config: breaker.Config{
			Policies:   policies,
			ConfigMaps: clientset.CoreV1().ConfigMaps(breakerNamespace),
			APIReader:  apiReader,
			Cache:      mgr.GetCache(),
		},
	}
	Expect(mgr.Add(loader)).To(Succeed())

	reconciler := NewReconciler(kubeClient, clientset.CoreV1().Nodes(), policies)
	Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

	done := make(chan error, 1)

	go func() {
		done <- mgr.Start(ctx)
	}()

	stopped := false
	stop = func() {
		if stopped {
			return
		}

		stopped = true

		cancel()
		Eventually(done).
			WithTimeout(30 * time.Second).
			Should(Receive(Not(HaveOccurred())))
	}

	DeferCleanup(stop)

	return stop
}

// chartRules are the rules of the ClusterRole of the controller in the chart.
var chartRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"incidents"},
		Verbs:     []string{"get", "list", "watch"},
	},
	{
		APIGroups: []string{incidentv1alpha1.GroupVersion.Group},
		Resources: []string{"incidents/status"},
		Verbs:     []string{"patch"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"nodes"},
		Verbs:     []string{"list", "watch", "patch"},
	},
}

// chartConfigMapRules are the rules of the Role of the controller in the chart, for the ConfigMaps of the breakers.
var chartConfigMapRules = []rbacv1.PolicyRule{{
	APIGroups: []string{""},
	Resources: []string{"configmaps"},
	Verbs:     []string{"get", "create", "update"},
}}

// configWithChartRules returns a config of a user with only the rules of the chart, after the authorizer allows them.
func configWithChartRules(ctx context.Context) *rest.Config {
	GinkgoHelper()

	user := uniqueName("quarantine")
	subjects := []rbacv1.Subject{{
		APIGroup: rbacv1.GroupName,
		Kind:     rbacv1.UserKind,
		Name:     user,
	}}

	for _, obj := range []client.Object{
		&rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: user},
			Rules:      chartRules,
		},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: user},
			Subjects:   subjects,
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "ClusterRole",
				Name:     user,
			},
		},
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Name: user, Namespace: breakerNamespace},
			Rules:      chartConfigMapRules,
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: user, Namespace: breakerNamespace},
			Subjects:   subjects,
			RoleRef: rbacv1.RoleRef{
				APIGroup: rbacv1.GroupName,
				Kind:     "Role",
				Name:     user,
			},
		},
	} {
		Expect(env.Client.Create(ctx, obj)).To(Succeed())
		DeferCleanup(deleteObject, obj)
	}

	for _, attributes := range []authorizationv1.ResourceAttributes{
		{
			Verb:        "patch",
			Group:       incidentv1alpha1.GroupVersion.Group,
			Resource:    "incidents",
			Subresource: "status",
		},
		{
			Verb:     "patch",
			Resource: "nodes",
		},
		{
			Verb:      "create",
			Resource:  "configmaps",
			Namespace: breakerNamespace,
		},
	} {
		Eventually(func(g Gomega) {
			review := &authorizationv1.SubjectAccessReview{
				Spec: authorizationv1.SubjectAccessReviewSpec{
					User:               user,
					ResourceAttributes: &attributes,
				},
			}
			g.Expect(env.Client.Create(ctx, review)).To(Succeed())
			g.Expect(review.Status.Allowed).To(BeTrue())
		}).Should(Succeed())
	}

	config := rest.CopyConfig(env.Config)
	config.Impersonate = rest.ImpersonationConfig{UserName: user}

	return config
}

// notReadyTaint is the taint that the admission plugin TaintNodesByCondition of the API server adds to a new Node.
const notReadyTaint = "node.kubernetes.io/not-ready"

// createNode creates a ready Node with the options and the hostname label that the kubelet sets, and returns it.
func createNode(ctx context.Context, name string, options ...func(*corev1.Node)) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{corev1.LabelHostname: name},
		},
	}
	for _, option := range options {
		option(node)
	}

	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(deleteObject, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	updateNode(ctx, name, removeTaint(notReadyTaint))

	return getNode(ctx, name)
}

// cordoned cordons the node.
func cordoned(node *corev1.Node) {
	node.Spec.Unschedulable = true
}

// withTaints returns an option that adds the taints to a Node.
func withTaints(taints ...corev1.Taint) func(*corev1.Node) {
	return func(node *corev1.Node) {
		node.Spec.Taints = append(node.Spec.Taints, taints...)
	}
}

// withLabels returns an option that sets the labels on a Node.
func withLabels(labels map[string]string) func(*corev1.Node) {
	return func(node *corev1.Node) {
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}

		for key, value := range labels {
			node.Labels[key] = value
		}
	}
}

// getNode reads the Node name from the API server.
func getNode(ctx context.Context, name string) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	return node
}

// updateNode changes the Node as someone else, such as an operator, does.
func updateNode(ctx context.Context, name string, mutate func(*corev1.Node)) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node := &corev1.Node{}
		if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
			return err
		}

		mutate(node)

		return env.Client.Update(ctx, node)
	})).To(Succeed())
}

// uncordon uncordons the node.
func uncordon(node *corev1.Node) {
	node.Spec.Unschedulable = false
}

// removeTaint returns a change that removes the taints with the key from a Node.
func removeTaint(key string) func(*corev1.Node) {
	return func(node *corev1.Node) {
		var taints []corev1.Taint

		for _, taint := range node.Spec.Taints {
			if taint.Key != key {
				taints = append(taints, taint)
			}
		}

		node.Spec.Taints = taints
	}
}

// deleteNode deletes the Node, and waits until it is gone.
func deleteNode(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	Eventually(func() bool {
		return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))
	}).Should(BeTrue())
}

// taintsOf returns the taints of the Node without TimeAdded.
func taintsOf(node *corev1.Node) []corev1.Taint {
	taints := make([]corev1.Taint, 0, len(node.Spec.Taints))
	for _, taint := range node.Spec.Taints {
		taint.TimeAdded = nil
		taints = append(taints, taint)
	}

	return taints
}

// The agents of the reports of the specs: namespace/name of their service accounts.
const (
	// monitor is the agent of each impact of the specs.
	monitor = "monitors/gpu-monitor"
	// secondMonitor is the agent of a second report of an impact.
	secondMonitor = "monitors/second-gpu-monitor"
)

// checkEntry is the open entry of a report of the check on the GPU: DeviceFailed when fatal, else DeviceDegraded.
func checkEntry(check, gpu string, fatal bool) incidentv1alpha1.IncidentEntry {
	entryType := incidentv1alpha1.IncidentTypeDeviceDegraded
	if fatal {
		entryType = incidentv1alpha1.IncidentTypeDeviceFailed
	}

	return incidentv1alpha1.IncidentEntry{
		Type: entryType,
		Impact: []incidentv1alpha1.Impact{{
			Entity: incidentv1alpha1.EntityOf(incidentv1alpha1.EntitySelector{Kind: "gpu", Match: gpu}),
			Reason: check,
			Agent:  monitor,
		}},
	}
}

// nodeEntry is the open entry of a report of the check on the node name: NodeFailed, with the node as selector.
func nodeEntry(check, name string) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: name},
		Impact:   []incidentv1alpha1.Impact{{Reason: check, Agent: monitor}},
	}
}

// reportedAgain returns the entry with one more impact: its first impact, which secondMonitor reports.
func reportedAgain(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	again := *entry.DeepCopy()
	impact := *again.Impact[0].DeepCopy()
	impact.Agent = secondMonitor
	again.Impact = append(again.Impact, impact)

	return again
}

// checkMatch matches the entries of the check, which is the reason of an impact of an entry.
func checkMatch(check string) incidentv1alpha1.Match {
	return incidentMatch(checkExpression(check))
}

// fatalCheckMatch matches the fatal entries of the check.
func fatalCheckMatch(check string) incidentv1alpha1.Match {
	return incidentMatch(checkExpression(check), "incident.type == 'DeviceFailed'")
}

// checkExpression returns the expression of an Incident rule that matches the entries of the check.
func checkExpression(check string) string {
	return fmt.Sprintf("incident.impact.exists(i, i.reason == '%s')", check)
}

// resolvedEntry returns the entry with each of its impacts resolved.
func resolvedEntry(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	resolved := *entry.DeepCopy()
	for i := range resolved.Impact {
		resolved.Impact[i].Resolved = true
	}

	return resolved
}

// entriesOf merges the entries as the incident service does: one entry for each type, with the impacts in order.
func entriesOf(entries []incidentv1alpha1.IncidentEntry) []incidentv1alpha1.IncidentEntry {
	var merged []incidentv1alpha1.IncidentEntry

	for _, entry := range entries {
		index := slices.IndexFunc(merged, func(mergedEntry incidentv1alpha1.IncidentEntry) bool {
			return mergedEntry.Type == entry.Type
		})
		if index < 0 {
			merged = append(merged, *entry.DeepCopy())

			continue
		}

		merged[index].Impact = append(merged[index].Impact, entry.DeepCopy().Impact...)
	}

	return merged
}

// nodeMetaOf returns the name and the UID of the Node name, or the UID name-uid when no such Node exists.
func nodeMetaOf(ctx context.Context, name string) *incidentv1alpha1.NodeMeta {
	GinkgoHelper()

	node := &corev1.Node{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)

		return &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")}
	}

	return &incidentv1alpha1.NodeMeta{Name: name, UID: node.UID}
}

// createIncident creates the Incident of the node with the entries and nodeMeta, as the incident service does.
func createIncident(
	ctx context.Context,
	name string,
	entries ...incidentv1alpha1.IncidentEntry,
) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.IncidentSpec{Incidents: entriesOf(entries), NodeMeta: nodeMetaOf(ctx, name)},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(removeIncident, name)

	return incident
}

// updateIncident changes the spec of the Incident with mutate, as the incident service or a user does.
func updateIncident(ctx context.Context, name string, mutate func(*incidentv1alpha1.IncidentSpec)) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		incident := &incidentv1alpha1.Incident{}
		if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
			return err
		}

		mutate(&incident.Spec)

		return env.Client.Update(ctx, incident)
	})).To(Succeed())
}

// setEntries replaces the entries of the Incident, as the incident service does.
func setEntries(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) {
	GinkgoHelper()

	updateIncident(ctx, name, func(spec *incidentv1alpha1.IncidentSpec) { spec.Incidents = entriesOf(entries) })
}

// setPaused sets responsePaused of the Incident, as a user does.
func setPaused(ctx context.Context, name string, paused bool) {
	GinkgoHelper()

	updateIncident(ctx, name, func(spec *incidentv1alpha1.IncidentSpec) { spec.ResponsePaused = paused })
}

// getIncident reads the Incident name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// quarantined returns the condition Quarantined of the Incident.
func quarantined(ctx context.Context, name string) *metav1.Condition {
	GinkgoHelper()

	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, incidentv1alpha1.ConditionQuarantined)
}

// expectQuarantined checks the condition Quarantined of the Incident, and returns the Incident.
func expectQuarantined(
	ctx context.Context,
	name string,
	status metav1.ConditionStatus,
	reason string,
) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	condition := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	Expect(condition).NotTo(BeNil(), "the Incident has no condition Quarantined")
	Expect(condition.Status).To(Equal(status), "message: %s", condition.Message)
	Expect(condition.Reason).To(Equal(reason), "message: %s", condition.Message)

	return incident
}

// removeIncident removes the finalizers of the Incident, and deletes it.
func removeIncident(ctx context.Context, name string) {
	incident := &incidentv1alpha1.Incident{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)
	if apierrors.IsNotFound(err) {
		return
	}

	Expect(err).NotTo(HaveOccurred())

	if len(incident.Finalizers) > 0 {
		patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, incident, patch))).To(Succeed())
	}

	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
}

// recordRemediated records Remediated with reason, as the remediation stage does with its validation.
func (s *quarantineStage) recordRemediated(ctx context.Context, name, reason string) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == incidentv1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionRemediated,
		status,
		reason,
		"Recorded by the spec",
	)

	_, err := stage.Record(ctx, env.Client, incident, remediationStage, &incidentv1alpha1.IncidentStatus{}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// deleteObject deletes the object, if it exists.
func deleteObject(ctx context.Context, obj client.Object) {
	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
}

// frozenInformers returns informers that have the objects of the API server as they are now, and then stop.
func frozenInformers(ctx context.Context) ctrlcache.Cache {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return frozenCache(ctx, healthcache.Options(policies, nil, nil, nil))
}

// frozenCache returns a cache with options that has the objects of the API server as they are now, and then stops.
func frozenCache(ctx context.Context, options ctrlcache.Options) ctrlcache.Cache {
	GinkgoHelper()

	frozen, err := ctrlcache.New(env.Config, withScheme(options))
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- frozen.Start(cacheCtx)
	}()

	Expect(frozen.WaitForCacheSync(cacheCtx)).To(BeTrue())

	for _, list := range []client.ObjectList{&corev1.NodeList{}, &incidentv1alpha1.IncidentList{}} {
		Eventually(func(g Gomega) {
			g.Expect(listVersions(ctx, g, frozen, list)).To(Equal(listVersions(ctx, g, env.Client, list)))
		}).Should(Succeed())
	}

	stop()
	Eventually(done).
		WithTimeout(30 * time.Second).
		Should(Receive(Not(HaveOccurred())))

	return frozen
}

// denyUpdates makes the API server deny each update of the object or its subresource, until the spec calls allow.
func denyUpdates(ctx context.Context, obj client.Object, subresource string) (allow func()) {
	GinkgoHelper()

	gvk, err := apiutil.GVKForObject(obj, env.Scheme)
	Expect(err).NotTo(HaveOccurred())

	mapping, err := env.Client.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
	Expect(err).NotTo(HaveOccurred())

	resource := mapping.Resource.Resource
	if subresource != "" {
		resource += "/" + subresource
	}

	name := uniqueName("deny")
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: new(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					ResourceNames: []string{obj.GetName()},
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{gvk.Group},
							APIVersions: []string{"*"},
							Resources:   []string{resource},
						},
					},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "false",
				Message:    "denied by the spec",
				Reason:     new(metav1.StatusReasonForbidden),
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
	Eventually(func() error { return dryRunUpdate(ctx, obj, subresource) }).
		WithTimeout(10 * time.Second).
		Should(Satisfy(apierrors.IsForbidden))

	allowed := false
	allowUpdates := func(ctx context.Context) {
		if allowed {
			return
		}

		allowed = true

		deleteObject(ctx, binding)
		deleteObject(ctx, policy)
		Eventually(func() error { return dryRunUpdate(ctx, obj, subresource) }).
			WithTimeout(10 * time.Second).
			Should(Succeed())
	}

	DeferCleanup(allowUpdates)

	return func() { allowUpdates(ctx) }
}

// dryRunUpdate sends a dry-run update of the current object or its subresource.
func dryRunUpdate(ctx context.Context, obj client.Object, subresource string) error {
	current, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		return fmt.Errorf("%T is not a client.Object", obj)
	}

	if err := env.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return err
	}

	if subresource == "status" {
		return env.Client.Status().Update(ctx, current, client.DryRunAll)
	}

	return env.Client.Update(ctx, current, client.DryRunAll)
}

// countUpdates watches the Node or the Incident, and returns a function that counts its updates since the call.
func countUpdates(ctx context.Context, obj client.Object) (count func() int) {
	GinkgoHelper()

	var list client.ObjectList = &corev1.NodeList{}
	if _, ok := obj.(*incidentv1alpha1.Incident); ok {
		list = &incidentv1alpha1.IncidentList{}
	}

	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())

	watchCtx, stop := context.WithCancel(ctx)
	DeferCleanup(stop)

	watcher, err := env.Client.Watch(
		watchCtx,
		list,
		client.MatchingFields{"metadata.name": obj.GetName()},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: obj.GetResourceVersion()}},
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(watcher.Stop)

	var (
		updates int
		last    string
	)

	return func() int {
		GinkgoHelper()

		current, ok := obj.DeepCopyObject().(client.Object)
		Expect(ok).To(BeTrue())
		Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(obj), current)).To(Succeed())

		for last != current.GetResourceVersion() {
			select {
			case event := <-watcher.ResultChan():
				if event.Type == watch.Modified {
					updates++
				}

				if changed, ok := event.Object.(client.Object); ok {
					last = changed.GetResourceVersion()
				}
			case <-time.After(10 * time.Second):
				Fail("the watch did not deliver the last change of " + obj.GetName())
			}
		}

		return updates
	}
}
