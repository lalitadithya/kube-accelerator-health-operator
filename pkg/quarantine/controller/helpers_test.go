package controller

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The field managers of the other stages, as their controllers name them. The specs record the sections of these
// stages as they do.
const (
	drainStage        = "drainer"
	revalidationStage = "revalidation"
)

var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}

// The policies of the specs.

// incidentMatch matches the failures for which every expression is true.
func incidentMatch(expressions ...string) v1alpha1.Match {
	rules := make([]v1alpha1.Rule, 0, len(expressions))
	for _, expression := range expressions {
		rules = append(rules, v1alpha1.Rule{Kind: v1alpha1.RuleKindIncident, Expression: expression})
	}

	return v1alpha1.Match{All: rules}
}

// matchAll matches every failure.
func matchAll() v1alpha1.Match {
	return incidentMatch("true")
}

func pipelinePolicy(name string, rules ...v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}
}

// sectionRule returns a rule with an enabled quarantine section: the cordon, the taint and the label of section.
func sectionRule(name string, match v1alpha1.Match, section v1alpha1.QuarantineSection) v1alpha1.PipelineRule {
	section.Enabled = true

	return v1alpha1.PipelineRule{Name: name, Match: match, Quarantine: &section}
}

func cordonRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return sectionRule(name, match, v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}})
}

func taintRule(name string, match v1alpha1.Match, key, value string, effect corev1.TaintEffect) v1alpha1.PipelineRule {
	return sectionRule(name, match,
		v1alpha1.QuarantineSection{Taint: &corev1.Taint{Key: key, Value: value, Effect: effect}})
}

func labelRule(name string, match v1alpha1.Match, key, value string) v1alpha1.PipelineRule {
	return sectionRule(name, match, v1alpha1.QuarantineSection{Label: &v1alpha1.QuarantineLabel{Key: key, Value: value}})
}

// optOutRule returns a rule whose quarantine section has `enabled: false`: it keeps the nodes of its failures out of
// the quarantine.
func optOutRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Quarantine: &v1alpha1.QuarantineSection{}}
}

// createPolicies creates the policies of a spec, which the stage reads when it starts.
func createPolicies(ctx context.Context, policies ...client.Object) {
	GinkgoHelper()

	for _, policy := range policies {
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
		DeferCleanup(deleteObject, policy)
	}
}

// quarantineStage is the quarantine controller of a spec, as newQuarantineController of cmd/controller-manager/app
// builds it. The cache of the stage has the options of the cache of production for the policies of the spec. The specs
// call its passes in place of the workqueue.
type quarantineStage struct {
	*Reconciler
	// informers is the cache of the manager of the stage.
	informers cache.Cache
}

// startStage reads the policies and their circuit breakers, as the controller does when it starts. It starts the cache
// of the stage with the options of production for the policies.
func startStage(ctx context.Context) *quarantineStage {
	GinkgoHelper()

	return startStageWith(ctx, nil, nil)
}

// startStageWith starts the stage with the informers nodeInformers for the Nodes. Its circuit breakers count the nodes
// and the Incidents of breakerInformers. A nil reader is the cache of the stage, which also holds the Incidents of the
// passes.
func startStageWith(ctx context.Context, nodeInformers, breakerInformers client.Reader) *quarantineStage {
	GinkgoHelper()

	return startStageWithNodes(ctx, nodeInformers, breakerInformers, env.Clientset.CoreV1().Nodes())
}

// startStageWithNodes starts the stage as startStageWith does. The stage reads the Nodes from the API server and
// patches them with nodes.
func startStageWithNodes(ctx context.Context, nodeInformers, breakerInformers client.Reader,
	nodes typedcorev1.NodeInterface) *quarantineStage {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	stageInformers := startCache(ctx, CacheOptions(NodeKeys(policies)))
	if nodeInformers == nil {
		nodeInformers = stageInformers
	}

	if breakerInformers == nil {
		breakerInformers = stageInformers
	}

	breakers, err := LoadCircuitBreakers(ctx, policies, breakerInformers, env.Clientset, breakerNamespace)
	Expect(err).NotTo(HaveOccurred())

	return &quarantineStage{
		Reconciler: NewReconciler(cachedClient(stageInformers), nodeInformers, nodes, policies, breakers),
		informers:  stageInformers,
	}
}

// nodeRequests counts the requests of a client to one Node: the reads and the patches.
type nodeRequests struct {
	reads, patches atomic.Int32
}

// roundTripperFunc is an http.RoundTripper of a function.
type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// countingNodes returns a client of the Nodes of the API server of the suite. It counts its requests to the Node name
// in requests.
func countingNodes(name string, requests *nodeRequests) typedcorev1.NodeInterface {
	GinkgoHelper()

	config := rest.CopyConfig(env.Config)
	config.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
			if request.URL.Path == "/api/v1/nodes/"+name {
				switch request.Method {
				case http.MethodGet:
					requests.reads.Add(1)
				case http.MethodPatch:
					requests.patches.Add(1)
				}
			}

			return next.RoundTrip(request)
		})
	})

	clientset, err := kubernetes.NewForConfig(config)
	Expect(err).NotTo(HaveOccurred())

	return clientset.CoreV1().Nodes()
}

// setRules replaces the rules of the policy.
func setRules(ctx context.Context, policy *v1alpha1.PipelinePolicy, rules ...v1alpha1.PipelineRule) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &v1alpha1.PipelinePolicy{}
		if err := env.Client.Get(ctx, client.ObjectKeyFromObject(policy), current); err != nil {
			return err
		}

		current.Spec.Rules = rules

		return env.Client.Update(ctx, current)
	})).To(Succeed())
}

// startCache starts a cache of the API server with options, the options of a cache of production. It waits until the
// cache has the Nodes and the Incidents. The cache stops when the spec ends.
func startCache(ctx context.Context, options cache.Options) cache.Cache {
	GinkgoHelper()

	started, err := cache.New(env.Config, withScheme(options))
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- started.Start(cacheCtx)
	}()

	DeferCleanup(func() {
		stop()
		Eventually(done).WithTimeout(30 * time.Second).Should(Receive(Not(HaveOccurred())))
	})

	Expect(started.WaitForCacheSync(cacheCtx)).To(BeTrue())
	syncCache(ctx, started)

	return started
}

// cachedClient returns a client that reads from c, as the client of a manager reads its cache, and writes to the API
// server.
func cachedClient(c cache.Cache) client.Client {
	GinkgoHelper()

	cl, err := client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: c}})
	Expect(err).NotTo(HaveOccurred())

	return cl
}

// newStage creates the policies, and starts the stage with them.
func newStage(ctx context.Context, policies ...client.Object) *quarantineStage {
	GinkgoHelper()

	createPolicies(ctx, policies...)

	return startStage(ctx)
}

// pass runs one pass of the stage for the Incident of the node, after the informers have the objects of the API
// server.
func (s *quarantineStage) pass(ctx context.Context, name string) (reconcile.Result, error) {
	GinkgoHelper()

	s.syncInformers(ctx)

	return s.Reconcile(ctx, stage.IncidentRequest(name))
}

// syncInformers waits until the cache of the stage holds the Nodes and the Incidents of the API server.
func (s *quarantineStage) syncInformers(ctx context.Context) {
	GinkgoHelper()

	syncCache(ctx, s.informers)
}

// runPass runs the steps of one pass of the stage on incident, which can be older than the Incident of the
// informers. It is the block of Reconcile after the read of the Incident. The steps get the part of incident that the
// cache keeps.
func (s *quarantineStage) runPass(ctx context.Context, incident *v1alpha1.Incident) error {
	incident = cachedIncident(incident.DeepCopy())

	proceed, finalizer, err := s.checkPreconditions(ctx, incident)
	if !proceed {
		if finalizer != controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
			return s.persistFinalizer(ctx, incident, finalizer)
		}

		return err
	}

	decision, err := s.decide(ctx, incident)
	if err != nil {
		return err
	}

	condition, _, err := s.execute(ctx, decision)
	if err != nil || !recordChanged(incident, decision.quarantine, condition) {
		return err
	}

	return s.persistCondition(ctx, incident, decision.quarantine, condition)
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

	for _, obj := range []client.Object{&v1alpha1.Incident{}, &corev1.Node{}} {
		err := env.Client.Get(ctx, client.ObjectKey{Name: name}, obj)
		Expect(client.IgnoreNotFound(err)).To(Succeed())
		versions += "/" + obj.GetResourceVersion()
	}

	return versions
}

// syncInformers waits until the informers of the suite hold the Nodes and the Incidents of the API server.
func syncInformers(ctx context.Context) {
	GinkgoHelper()

	syncCache(ctx, informers)
}

// syncCache waits until c holds the Nodes and the Incidents of the API server.
func syncCache(ctx context.Context, c client.Reader) {
	GinkgoHelper()

	for _, list := range []client.ObjectList{&corev1.NodeList{}, &v1alpha1.IncidentList{}} {
		Eventually(func(g Gomega) {
			g.Expect(listVersions(ctx, g, c, list)).To(Equal(listVersions(ctx, g, env.Client, list)))
		}).Should(Succeed())
	}
}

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

// runController runs the controller and its watches in a manager, as cmd/controller-manager/app does, with the
// policies that exist. The manager stops when the spec ends, or when the spec calls the returned function.
func runController() (stop func()) {
	GinkgoHelper()

	ctx, cancel := context.WithCancel(context.Background())

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = withScheme(CacheOptions(NodeKeys(policies)))

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	breakers, err := LoadCircuitBreakers(ctx, policies, mgr.GetCache(), env.Clientset, breakerNamespace)
	Expect(err).NotTo(HaveOccurred())

	r := NewReconciler(mgr.GetClient(), mgr.GetCache(), env.Clientset.CoreV1().Nodes(), policies, breakers)
	Expect(r.SetupWithManager(mgr)).To(Succeed())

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
		Eventually(done).WithTimeout(30 * time.Second).Should(Receive(Not(HaveOccurred())))
	}
	DeferCleanup(stop)

	return stop
}

// Nodes.

// notReadyTaint is the taint that the admission plugin TaintNodesByCondition of the API server adds to a new Node.
const notReadyTaint = "node.kubernetes.io/not-ready"

// createNode creates a Node with the options. The Node has the hostname label that the kubelet sets, so a rule that
// reads the labels can evaluate. It removes the taint that the API server adds to a new Node. Thus the Node has only
// the taints of the options, as a ready Node does.
func createNode(ctx context.Context, name string, options ...func(*corev1.Node)) *corev1.Node {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name,
		Labels: map[string]string{corev1.LabelHostname: name}}}
	for _, option := range options {
		option(node)
	}

	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(deleteObject, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	updateNode(ctx, name, removeTaint(notReadyTaint))

	return getNode(ctx, name)
}

func cordoned(node *corev1.Node) {
	node.Spec.Unschedulable = true
}

func withTaints(taints ...corev1.Taint) func(*corev1.Node) {
	return func(node *corev1.Node) {
		node.Spec.Taints = append(node.Spec.Taints, taints...)
	}
}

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

func uncordon(node *corev1.Node) {
	node.Spec.Unschedulable = false
}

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

// Incidents.

// The incident service writes a fatal report of a check on a GPU as an open DeviceFailed entry, and other reports as
// DeviceDegraded entries. The GPU is the impact, and the check is its reason. Thus a rule set of fault-quarantine for a
// check matches the reason, and isFatal matches DeviceFailed.

// checkFailure is the open failure of a report of the check on the GPU.
func checkFailure(check, gpu string, fatal bool) v1alpha1.IncidentEntry {
	incidentType := v1alpha1.IncidentTypeDeviceDegraded
	if fatal {
		incidentType = v1alpha1.IncidentTypeDeviceFailed
	}

	return v1alpha1.IncidentEntry{Type: incidentType, Status: metav1.ConditionTrue, Message: check + " on " + gpu,
		Impact: []v1alpha1.Impact{{Selector: v1alpha1.EntitySelector{Kind: "GPU", Match: gpu}, Reasons: []string{check}}}}
}

// checkMatch matches the failures of the check.
func checkMatch(check string) v1alpha1.Match {
	return incidentMatch(checkExpression(check))
}

// fatalCheckMatch matches the fatal failures of the check.
func fatalCheckMatch(check string) v1alpha1.Match {
	return incidentMatch(checkExpression(check), "incident.type == 'DeviceFailed'")
}

func checkExpression(check string) string {
	return fmt.Sprintf("has(incident.impact) && incident.impact.exists(i, has(i.reasons) && '%s' in i.reasons)", check)
}

// resolvedFailure returns the failure with the status False.
func resolvedFailure(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Status = metav1.ConditionFalse

	return entry
}

// createIncident creates the Incident of the node, as the incident service does.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(removeIncident, name)

	return incident
}

// setFailures replaces the failures of the Incident, as the incident service does.
func setFailures(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		incident := &v1alpha1.Incident{}
		if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
			return err
		}

		incident.Spec.Incidents = entries

		return env.Client.Update(ctx, incident)
	})).To(Succeed())
}

func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// quarantined returns the condition Quarantined of the Incident.
func quarantined(ctx context.Context, name string) *metav1.Condition {
	GinkgoHelper()

	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionQuarantined)
}

// expectQuarantined checks the condition Quarantined of the Incident, and returns the Incident.
func expectQuarantined(ctx context.Context, name string, status metav1.ConditionStatus,
	reason string) *v1alpha1.Incident {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)
	Expect(condition).NotTo(BeNil(), "the Incident has no condition Quarantined")
	Expect(condition.Status).To(Equal(status), "message: %s", condition.Message)
	Expect(condition.Reason).To(Equal(reason), "message: %s", condition.Message)

	return incident
}

// removeIncident removes the finalizers of the Incident, and deletes it.
func removeIncident(ctx context.Context, name string) {
	incident := &v1alpha1.Incident{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)
	if apierrors.IsNotFound(err) {
		return
	}

	Expect(err).NotTo(HaveOccurred())

	if len(incident.Finalizers) > 0 {
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, incident,
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
	}

	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
}

// The other stages, which write their sections of the status as the drain and the revalidation stages do.

// recordFullDrain records the drain of the whole node, as the drain stage does.
func (s *quarantineStage) recordFullDrain(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, drainStage,
		&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{RuleSet: "drain/all"}},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained the node"))
	Expect(err).NotTo(HaveOccurred())
}

// recordRevalidation records the revalidation of the node, as the revalidation stage does: the reason of the condition
// Revalidated, and the ValidationRequest of the revalidation, which is empty when the node gets no validation.
func (s *quarantineStage) recordRevalidation(ctx context.Context, name, reason, request string, tests ...string) {
	GinkgoHelper()

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	incident := getIncident(ctx, name)

	var revalidation *v1alpha1.RevalidationStatus
	if request != "" || len(tests) > 0 {
		revalidation = &v1alpha1.RevalidationStatus{Request: request, Tests: tests}
	}

	_, err := stage.Record(ctx, env.Client, incident, revalidationStage,
		&v1alpha1.IncidentStatus{Revalidation: revalidation},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, status, reason, "Recorded by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// ValidationRequests.

// createValidationRequest creates a ValidationRequest of the tests on the nodes.
func createValidationRequest(ctx context.Context, name string, nodes []string,
	tests ...string) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	vr := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ValidationRequestSpec{Tests: tests, Trigger: v1alpha1.ValidationTriggerRevalidation},
	}
	for _, node := range nodes {
		vr.Spec.Targets = append(vr.Spec.Targets, v1alpha1.ValidationTarget{Name: node})
	}

	Expect(env.Client.Create(ctx, vr)).To(Succeed())
	DeferCleanup(deleteObject, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}})

	return vr
}

// setValidationPhase sets the phase of the ValidationRequest, as the lifecycle stage does, with a completion time for
// a request that ended.
func setValidationPhase(ctx context.Context, name string, phase v1alpha1.ValidationPhase) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		vr := &v1alpha1.ValidationRequest{}
		if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, vr); err != nil {
			return err
		}

		vr.Status.Phase = phase
		if phase == v1alpha1.ValidationPhaseSucceeded || phase == v1alpha1.ValidationPhaseFailed {
			vr.Status.CompletionTime = new(metav1.Now())
		}

		return env.Client.Status().Update(ctx, vr)
	})).To(Succeed())
}

// deleteObject deletes the object, if it exists.
func deleteObject(ctx context.Context, obj client.Object) {
	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
}

// frozenInformers returns informers that have the objects of the API server as they are now, and then stop. They lag
// behind each later change, as informers do before they deliver an event. A stopped informer still serves its
// objects.
func frozenInformers(ctx context.Context) cache.Cache {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return frozenCache(ctx, CacheOptions(NodeKeys(policies)))
}

// frozenCache returns a cache with options that has the objects of the API server as they are now, and then stops, as
// frozenInformers does.
func frozenCache(ctx context.Context, options cache.Options) cache.Cache {
	GinkgoHelper()

	frozen, err := cache.New(env.Config, withScheme(options))
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, stop := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- frozen.Start(cacheCtx)
	}()

	Expect(frozen.WaitForCacheSync(cacheCtx)).To(BeTrue())

	for _, list := range []client.ObjectList{&corev1.NodeList{}, &v1alpha1.IncidentList{}} {
		Eventually(func(g Gomega) {
			g.Expect(listVersions(ctx, g, frozen, list)).To(Equal(listVersions(ctx, g, env.Client, list)))
		}).Should(Succeed())
	}

	stop()
	Eventually(done).WithTimeout(30 * time.Second).Should(Receive(Not(HaveOccurred())))

	return frozen
}

// denyUpdates makes the API server deny each update of the object, or of its subresource when subresource is not
// empty. A ValidatingAdmissionPolicy denies them, as an admission webhook or an unavailable API server can. It returns
// a function that lifts the denial. Both wait until the API server applies the change of the policy.
func denyUpdates(ctx context.Context, obj client.Object, subresource string) (allow func()) {
	GinkgoHelper()

	return denyUpdatesUnless(ctx, obj, subresource, "false", nil)
}

// denyUpdatesUnless makes the API server deny each update of the object, or of its subresource, for which the CEL
// expression is false. probe changes a copy of the object into an update that the policy denies, to check that the
// API server applies the policy. probe is nil for an expression that denies each update.
func denyUpdatesUnless(ctx context.Context, obj client.Object, subresource, expression string,
	probe func(client.Object)) (allow func()) {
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
				Expression: expression,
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
	Eventually(func() error { return dryRunUpdate(ctx, obj, subresource, probe) }).
		WithTimeout(10 * time.Second).Should(Satisfy(apierrors.IsForbidden))

	allowed := false
	lift := func(ctx context.Context) {
		if allowed {
			return
		}

		allowed = true

		deleteObject(ctx, binding)
		deleteObject(ctx, policy)
		Eventually(func() error { return dryRunUpdate(ctx, obj, subresource, probe) }).
			WithTimeout(10 * time.Second).Should(Succeed())
	}
	DeferCleanup(lift)

	return func() { lift(ctx) }
}

// dryRunUpdate sends a dry-run update of the current object, or of its subresource. When probe is not nil, probe
// changes the object first.
func dryRunUpdate(ctx context.Context, obj client.Object, subresource string, probe func(client.Object)) error {
	current, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		return fmt.Errorf("%T is not a client.Object", obj)
	}

	if err := env.Client.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return err
	}

	if probe != nil {
		probe(current)
	}

	if subresource == "status" {
		return env.Client.Status().Update(ctx, current, client.DryRunAll)
	}

	return env.Client.Update(ctx, current, client.DryRunAll)
}

// countUpdates watches the Node or the Incident. It returns a function that returns how many times the object changed
// since, after the watch delivered its last change.
func countUpdates(ctx context.Context, obj client.Object) (count func() int) {
	GinkgoHelper()

	var list client.ObjectList = &corev1.NodeList{}
	if _, ok := obj.(*v1alpha1.Incident); ok {
		list = &v1alpha1.IncidentList{}
	}

	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())

	watchCtx, stop := context.WithCancel(ctx)
	DeferCleanup(stop)

	watcher, err := env.Client.Watch(watchCtx, list, client.MatchingFields{"metadata.name": obj.GetName()},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: obj.GetResourceVersion()}})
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
