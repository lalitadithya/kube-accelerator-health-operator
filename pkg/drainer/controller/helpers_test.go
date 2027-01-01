package controller

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// agent is the agent of the impacts of the specs: the namespace/name of its service account.
const agent = "monitors/health-monitor"

// gpuReason is the reason of the GPU impacts of the specs.
const gpuReason = "GpuDoubleBitEccError"

// requestNamespace is the namespace of the DrainRequests of the drainers of the specs.
const requestNamespace = "drain-requests"

// testNamespace is the namespace of the test objects of the validation, whose labelled pods the drain leaves.
const testNamespace = "validation-tests"

// The time limits of the drainers of the specs.
const (
	// evictionTimeout is the eviction timeout of the drainers: short, so that a spec sees an evicted pod become overdue.
	evictionTimeout = 2 * time.Second
	// notReadyTimeout is the NotReady limit of the drainers, the default of the controller-manager.
	notReadyTimeout = 5 * time.Minute
)

// names counts the objects that the specs create, so each object has a name of its own.
var names atomic.Int64

// uniqueName returns a name that starts with prefix and that no other object of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// gpuKinds returns a GPU kind with the sources of the device plugin and of the DRA driver of the GPUs.
func gpuKinds() incidentv1alpha1.DeviceKinds {
	return incidentv1alpha1.DeviceKinds{
		"gpu": {
			Devices: []incidentv1alpha1.DeviceSource{
				{
					ResourceNames:    []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"},
					ReplicaSeparator: "::",
				},
				{
					Driver:               "gpu.nvidia.com",
					DeviceClasses:        []string{"gpu.nvidia.com"},
					EntityValueAttribute: "uuid",
				},
			},
		},
	}
}

// drainer is a Reconciler of the drain stage with its cache, as the controller-manager runs them.
type drainer struct {
	*Reconciler
	// cache is the cache of the drainer, with the options and the indexes of the controller-manager.
	cache ctrlcache.Cache
}

// loadPolicies reads the PipelinePolicies once, and compiles their drain policies with kinds, as the drainer starts.
func loadPolicies(ctx context.Context, kinds incidentv1alpha1.DeviceKinds) *pipelinepolicy.Policies {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())
	Expect(evaluator.CompilePolicies(ctx, policies, kinds)).To(Succeed())

	return policies
}

// newDrainer returns a drainer that starts now, with kinds, and that reads through a cache of production.
func newDrainer(ctx context.Context, kinds incidentv1alpha1.DeviceKinds) *drainer {
	GinkgoHelper()

	return buildDrainer(ctx, kinds, notReadyTimeout, nil)
}

// buildDrainer returns a drainer as newDrainer does with the NotReady limit notReady, which reads through intercept.
func buildDrainer(
	ctx context.Context,
	kinds incidentv1alpha1.DeviceKinds,
	notReady time.Duration,
	intercept *interceptor.Funcs,
) *drainer {
	GinkgoHelper()

	policies := loadPolicies(ctx, kinds)
	cache, _ := startCache(ctx, policies, kinds)

	Expect(breaker.Load(ctx, breakerConfig(policies, cache))).To(Succeed())

	reader, err := client.NewWithWatch(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: cache},
	})
	Expect(err).NotTo(HaveOccurred())

	if intercept != nil {
		reader = interceptor.NewClient(reader, *intercept)
	}

	drainEvaluator := evaluator.NewNodeDrainEvaluator(
		policies,
		reader,
		controllerClientset,
		kinds,
		evictionTimeout,
		notReady,
		testNamespace,
	)

	return &drainer{
		Reconciler: NewReconciler(reader, controllerClientset, kinds, drainEvaluator, policies, requestNamespace),
		cache:      cache,
	}
}

// startCache starts a cache of the manager with the options and the indexes of production, and returns its stop.
func startCache(
	ctx context.Context,
	policies *pipelinepolicy.Policies,
	kinds incidentv1alpha1.DeviceKinds,
) (ctrlcache.Cache, func()) {
	GinkgoHelper()

	options := healthcache.Options(policies, nil, &readiness.Criteria{}, kinds)
	options.Scheme = env.Scheme

	cache, err := ctrlcache.New(env.ManagerConfig, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, cache, kinds)).Error().NotTo(HaveOccurred())

	informerObjects := []client.Object{
		&incidentv1alpha1.Incident{},
		&corev1.Node{},
		&corev1.Pod{},
		&incidentv1alpha1.DrainRequest{},
	}

	for _, object := range informerObjects {
		_, err := cache.GetInformer(ctx, object)
		Expect(err).NotTo(HaveOccurred())
	}

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(cache.Start(cacheCtx)).To(Succeed())
	}()

	stop := sync.OnceFunc(func() {
		cancel()
		<-done
	})
	DeferCleanup(stop)

	Expect(cache.WaitForCacheSync(ctx)).To(BeTrue())

	return cache, stop
}

// sync waits until the cache of d has the Incidents, Nodes, pods, DrainRequests and claims as the API server has them.
func (d *drainer) sync(ctx context.Context) {
	GinkgoHelper()

	lists := []func() client.ObjectList{
		func() client.ObjectList { return &incidentv1alpha1.IncidentList{} },
		func() client.ObjectList { return &corev1.NodeList{} },
		func() client.ObjectList { return &corev1.PodList{} },
		func() client.ObjectList { return &incidentv1alpha1.DrainRequestList{} },
	}

	if len(d.kinds) > 0 {
		lists = append(lists, func() client.ObjectList { return &resourcev1.ResourceClaimList{} })
	}

	Eventually(func(g Gomega) {
		for _, list := range lists {
			g.Expect(versions(ctx, g, d.cache, list())).To(Equal(versions(ctx, g, env.Client, list())))
		}
	}).
		WithContext(ctx).
		WithTimeout(eventuallyTimeout).
		WithPolling(pollingInterval).
		Should(Succeed())
}

// versions lists the objects of list with reader, and returns the resource version of each by namespace and name.
func versions(ctx context.Context, g Gomega, reader client.Reader, list client.ObjectList) map[string]string {
	g.Expect(reader.List(ctx, list)).To(Succeed())

	found := map[string]string{}

	g.Expect(meta.EachListItem(list, func(obj runtime.Object) error {
		object, ok := obj.(client.Object)
		if !ok {
			return fmt.Errorf("%T is not a client.Object", obj)
		}

		found[object.GetNamespace()+"/"+object.GetName()] = object.GetResourceVersion()

		return nil
	})).To(Succeed())

	return found
}

// agedClient is a client that reads each Incident with a creation time that is age earlier.
type agedClient struct {
	client.Client
	// age is the time that the client takes from the creation time of each Incident that it reads.
	age time.Duration
}

// Get reads obj, and moves the creation time of an Incident back by age.
func (c agedClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}

	if incident, ok := obj.(*incidentv1alpha1.Incident); ok {
		incident.CreationTimestamp = metav1.NewTime(incident.CreationTimestamp.Add(-c.age))
	}

	return nil
}

// ageDrain records the start of the drain of the Incident name age earlier, as when the drain started age ago.
func ageDrain(ctx context.Context, name string, age time.Duration) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	drain := incident.Status.Drain.DeepCopy()
	drain.StartedAt = ptr.To(metav1.NewTime(drain.StartedAt.Add(-age)))
	drained := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionDrained)

	_, err := stage.Record(
		ctx,
		env.Client,
		incident,
		sharedtypes.DrainerController,
		&incidentv1alpha1.IncidentStatus{Drain: drain},
		*drained,
	)
	Expect(err).NotTo(HaveOccurred())
}

// newAgedDrainer returns a drainer as newDrainer does, which reads each Incident as created age earlier.
func newAgedDrainer(ctx context.Context, kinds incidentv1alpha1.DeviceKinds, age time.Duration) *drainer {
	GinkgoHelper()

	reconciler := newDrainer(ctx, kinds)
	reconciler.client = agedClient{Client: reconciler.client, age: age}

	return reconciler
}

// newLaggingDrainer returns a drainer as newDrainer does, whose cache of the DrainRequests syncs now and then stops.
func newLaggingDrainer(ctx context.Context, kinds incidentv1alpha1.DeviceKinds) *drainer {
	GinkgoHelper()

	requestCache, stopRequests := startCache(ctx, loadPolicies(ctx, kinds), kinds)
	stopRequests()

	lagging := newDrainer(ctx, kinds)

	reader, err := client.NewWithWatch(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: laggingReader{drainRequests: requestCache, fresh: lagging.cache}},
	})
	Expect(err).NotTo(HaveOccurred())

	lagging.client = reader

	return lagging
}

// startManager runs the drainer in a manager with the cache and the RBAC of production, until the spec ends.
func startManager(ctx context.Context, kinds incidentv1alpha1.DeviceKinds) {
	policies := loadPolicies(ctx, kinds)

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, &readiness.Criteria{}, kinds)

	mgr, err := env.NewManager(options, serviceAccount)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), kinds)).Error().NotTo(HaveOccurred())

	drainEvaluator := evaluator.NewNodeDrainEvaluator(
		policies,
		mgr.GetClient(),
		controllerClientset,
		kinds,
		evictionTimeout,
		notReadyTimeout,
		testNamespace,
	)

	breaker.Reset()
	Expect(mgr.Add(&breaker.Loader{Config: breakerConfig(policies, mgr.GetCache())})).To(Succeed())

	reconciler := NewReconciler(mgr.GetClient(), controllerClientset, kinds, drainEvaluator, policies, requestNamespace)
	Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

	mgrCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(mgrCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		<-done
	})
}

// breakerConfig returns the input of the load of the circuit breakers of policies, which counts the Nodes of cache.
func breakerConfig(policies *pipelinepolicy.Policies, cache ctrlcache.Cache) breaker.Config {
	return breaker.Config{
		Policies:   policies,
		ConfigMaps: env.Clientset.CoreV1().ConfigMaps(metav1.NamespaceDefault),
		APIReader:  env.Client,
		Cache:      cache,
	}
}

// createBreakerPolicy creates a PipelinePolicy with rules, deleted with the ConfigMaps of their breakers at the end.
func createBreakerPolicy(ctx context.Context, rules ...incidentv1alpha1.PipelineRule) *incidentv1alpha1.PipelinePolicy {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("breaker-policy")},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		for _, rule := range rules {
			configMap := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      breaker.ConfigMapName(rule.Name),
					Namespace: metav1.NamespaceDefault,
				},
			}
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, configMap))).To(Succeed())
		}

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// withBreaker returns rule with a quarantine that cordons, and a circuit breaker that allows one quarantine.
func withBreaker(rule incidentv1alpha1.PipelineRule) incidentv1alpha1.PipelineRule {
	rule.Quarantine = &incidentv1alpha1.QuarantinePolicy{
		Enabled: true,
		Cordon:  &incidentv1alpha1.Cordon{Enabled: true},
	}
	rule.CircuitBreaker = &incidentv1alpha1.CircuitBreakerPolicy{
		Enabled:        true,
		MaxQuarantined: ptr.To(intstr.FromInt32(1)),
	}

	return rule
}

// breakerRule is the rule nodes: it matches no entry, and its circuit breaker allows one quarantine.
func breakerRule() incidentv1alpha1.PipelineRule {
	return withBreaker(incidentv1alpha1.PipelineRule{
		Name: "nodes",
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{
				Kind:       incidentv1alpha1.RuleKindIncident,
				Expression: "false",
			}},
		},
	})
}

// tripBreaker creates the ConfigMap of the breaker of the rule of policy, TRIPPED, as a trip left it.
func tripBreaker(ctx context.Context, policy *incidentv1alpha1.PipelinePolicy, rule string) {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      breaker.ConfigMapName(rule),
			Namespace: metav1.NamespaceDefault,
			Labels:    map[string]string{incidentv1alpha1.CircuitBreakerLabel: incidentv1alpha1.CircuitBreakerLabelValue},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: incidentv1alpha1.GroupVersion.String(),
				Kind:       "PipelinePolicy",
				Name:       policy.Name,
				UID:        policy.UID,
			}},
		},
		Data: map[string]string{breaker.StateKey: string(breaker.StateTripped)},
	}
	Expect(env.Client.Create(ctx, configMap)).To(Succeed())
}

// setBreakerState sets the breaker of the rule to state in its ConfigMap, as an operator does before a restart.
func setBreakerState(ctx context.Context, rule string, state breaker.State) {
	configMap := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: breaker.ConfigMapName(rule)}
	Expect(env.Client.Get(ctx, key, configMap)).To(Succeed())

	configMap.Data[breaker.StateKey] = string(state)
	Expect(env.Client.Update(ctx, configMap)).To(Succeed())
}

// createPolicy creates a PipelinePolicy with rules, and deletes it at the end of the spec.
func createPolicy(ctx context.Context, rules ...incidentv1alpha1.PipelineRule) {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})
}

// nodeMatch returns a match of one Node rule with expression.
func nodeMatch(expression string) incidentv1alpha1.Match {
	return incidentv1alpha1.Match{
		All: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindNode, Expression: expression}},
	}
}

// drainRule returns a rule named drain for every node, with a drain policy that moves the pods with podPolicies.
func drainRule(podPolicies ...incidentv1alpha1.PodPolicy) incidentv1alpha1.PipelineRule {
	return namedDrainRule("drain", nodeMatch("true"), podPolicies...)
}

// namedDrainRule returns a rule named name with match, and a drain policy that moves the pods with podPolicies.
func namedDrainRule(
	name string,
	match incidentv1alpha1.Match,
	podPolicies ...incidentv1alpha1.PodPolicy,
) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:  name,
		Match: match,
		Drain: &incidentv1alpha1.DrainPolicy{Enabled: true, PodPolicies: podPolicies},
	}
}

// stopRule returns a rule named name with priority and match, and a drain policy that turns the drain off.
func stopRule(name string, priority int32, match incidentv1alpha1.Match) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:     name,
		Priority: priority,
		Match:    match,
		Drain:    &incidentv1alpha1.DrainPolicy{Enabled: false},
	}
}

// evictPolicy creates a PipelinePolicy that evicts every pod of every node.
func evictPolicy(ctx context.Context) {
	createPolicy(ctx, drainRule(incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict}))
}

// evictPlan returns the plan of evictPolicy for an entry of the type with one impact: the devices, or the whole node.
func evictPlan(
	entryType incidentv1alpha1.IncidentType,
	devices ...incidentv1alpha1.EntitySelector,
) *incidentv1alpha1.DrainPlan {
	return &incidentv1alpha1.DrainPlan{
		Type:        entryType,
		Devices:     devices,
		PodPolicies: []incidentv1alpha1.PodPolicy{{Mode: incidentv1alpha1.DrainModeEvict}},
		Revision:    1,
	}
}

// timeoutPlan returns the plan of a rule with timeoutPolicy for every pod, for a node entry with one impact.
func timeoutPlan(timeout time.Duration) *incidentv1alpha1.DrainPlan {
	return &incidentv1alpha1.DrainPlan{
		Type:        incidentv1alpha1.IncidentTypeNodeFailed,
		PodPolicies: []incidentv1alpha1.PodPolicy{timeoutPolicy(nil, timeout)},
		Revision:    1,
	}
}

// timeoutPolicy returns a pod policy that deletes the selected pods after timeout.
func timeoutPolicy(selector *metav1.LabelSelector, timeout time.Duration) incidentv1alpha1.PodPolicy {
	return incidentv1alpha1.PodPolicy{
		PodSelector: selector,
		Mode:        incidentv1alpha1.DrainModeDeleteAfterTimeout,
		Timeout:     &metav1.Duration{Duration: timeout},
	}
}

// labelled returns a selector of the pods with the label key=value.
func labelled(key, value string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{key: value}}
}

// updateNode applies mutate to the Node name in the API server, and tries again after a conflict.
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

// createNode creates a Node with labels and the hostname label, and deletes it at the end of the spec.
func createNode(ctx context.Context, labels map[string]string) *corev1.Node {
	name := uniqueName("node")
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{corev1.LabelHostname: name},
		},
	}
	maps.Copy(node.Labels, labels)
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})

	return node
}

// createNamespace creates a namespace with a unique name, which stays after the spec.
func createNamespace(ctx context.Context) string {
	return createNamedNamespace(ctx, uniqueName("ns"))
}

// createNamedNamespace creates the namespace name, which stays after the spec.
func createNamedNamespace(ctx context.Context, name string) string {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())

	return namespace.Name
}

// podOption sets a field of a pod of createPod.
type podOption func(*corev1.Pod)

// withLabels sets the labels of the pod.
func withLabels(labels map[string]string) podOption {
	return func(pod *corev1.Pod) { pod.Labels = labels }
}

// withGrace sets the termination grace period of the pod.
func withGrace(seconds int64) podOption {
	return func(pod *corev1.Pod) { pod.Spec.TerminationGracePeriodSeconds = new(seconds) }
}

// onGPU gives the pod one GPU of the device plugin, and the device annotation that lists the GPU as gpu.
func onGPU(gpu string) podOption {
	return func(pod *corev1.Pod) {
		annotation := `{"devices":{"nvidia.com/gpu":["` + gpu + `"]}}`
		pod.Annotations = map[string]string{incidentv1alpha1.PodDeviceAnnotationName: annotation}
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	}
}

// ownedBy gives the pod a controller of the kind.
func ownedBy(apiVersion, kind string) podOption {
	return func(pod *corev1.Pod) {
		pod.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: apiVersion,
			Kind:       kind,
			Name:       "owner",
			UID:        "owner-uid",
			Controller: new(true),
		}}
	}
}

// createPod creates a pod of the node, and force-deletes it at the end of the spec.
func createPod(ctx context.Context, namespace, name, nodeName string, options ...podOption) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "worker", Image: "busybox"}},
		},
	}

	for _, option := range options {
		option(pod)
	}

	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(endPod, namespace, name)

	return pod
}

// setPodStatus sets the phase and the condition Ready of the pod, or no condition Ready for a zero readySince.
func setPodStatus(
	ctx context.Context,
	pod *corev1.Pod,
	phase corev1.PodPhase,
	ready corev1.ConditionStatus,
	readySince time.Time,
) {
	current := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), current)).To(Succeed())

	current.Status.Phase = phase
	current.Status.Conditions = nil

	if !readySince.IsZero() {
		current.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodReady,
			Status:             ready,
			LastTransitionTime: metav1.NewTime(readySince),
		}}
	}

	Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
}

// runPod reports the pod Running and Ready, as the kubelet does after it starts the containers.
func runPod(ctx context.Context, pod *corev1.Pod) {
	setPodStatus(ctx, pod, corev1.PodRunning, corev1.ConditionTrue, time.Now())
}

// completePod reports the pod Succeeded, as the kubelet does after its containers exit.
func completePod(ctx context.Context, pod *corev1.Pod) {
	setPodStatus(ctx, pod, corev1.PodSucceeded, corev1.ConditionFalse, time.Now())
}

// endPod deletes the pod with no grace period, as the kubelet does when the containers of a deleted pod end.
func endPod(ctx context.Context, namespace, name string) {
	pods := env.Clientset.CoreV1().Pods(namespace)

	err := pods.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			Expect(err).NotTo(HaveOccurred())
		}
	}
}

// deletePod deletes the pod with a grace period of seconds, as an eviction does, and returns the deleted pod.
func deletePod(ctx context.Context, namespace, name string, seconds int64) *corev1.Pod {
	GinkgoHelper()

	pods := env.Clientset.CoreV1().Pods(namespace)
	Expect(pods.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(seconds)})).To(Succeed())

	terminating := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, terminating)).To(Succeed())
	Expect(terminating.DeletionTimestamp).NotTo(BeNil())

	return terminating
}

// waitPast waits until the deleted pod is seconds past its deletion time, which is the end of its grace period.
func waitPast(pod *corev1.Pod, seconds int64) {
	GinkgoHelper()

	deadline := pod.DeletionTimestamp.Add(time.Duration(seconds) * time.Second)

	Eventually(func() bool { return time.Now().After(deadline) }).Should(BeTrue())
}

// evicted reports whether the drainer evicted or deleted the pod: it is gone, or it has a deletion time.
func evicted(ctx context.Context, namespace, name string) bool {
	pod := &corev1.Pod{}

	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return pod.DeletionTimestamp != nil
}

// gone reports whether the pod is gone, as after a forced deletion.
func gone(ctx context.Context, namespace, name string) bool {
	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &corev1.Pod{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return true
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return false
}

// blockEvictions creates a PodDisruptionBudget that refuses the eviction of the pod key=value, and returns its delete.
func blockEvictions(ctx context.Context, namespace, key, value string) func() {
	budget := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("pdb"), Namespace: namespace},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector:       labelled(key, value),
			MaxUnavailable: new(intstr.FromInt32(0)),
		},
	}
	Expect(env.Client.Create(ctx, budget)).To(Succeed())

	budget.Status = policyv1.PodDisruptionBudgetStatus{
		ObservedGeneration: budget.Generation,
		DisruptionsAllowed: 0,
		CurrentHealthy:     1,
		DesiredHealthy:     1,
		ExpectedPods:       1,
	}
	Expect(env.Client.Status().Update(ctx, budget)).To(Succeed())

	unblock := func() {
		Expect(client.IgnoreNotFound(env.Client.Delete(context.Background(), budget))).To(Succeed())
	}
	DeferCleanup(unblock)

	return unblock
}

// nodeEntry returns an unresolved entry of the node, whose recovery is a reboot.
func nodeEntry(nodeName string) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName},
		Impact: []incidentv1alpha1.Impact{{
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
			Reason:         "DeviceFellOffBus",
			Agent:          agent,
			Revision:       1,
		}},
	}
}

// gpuImpact returns the unresolved impact on the GPU id of an entry whose recovery is a reset of the GPU.
func gpuImpact(id string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Entity:         incidentv1alpha1.EntityOf(gpu(id)),
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
		Reason:         gpuReason,
		Agent:          agent,
		Revision:       1,
	}
}

// gpuEntry returns the unresolved entry of the GPUs, which the incident service aggregates in one entry.
func gpuEntry(gpus ...string) incidentv1alpha1.IncidentEntry {
	entry := incidentv1alpha1.IncidentEntry{Type: incidentv1alpha1.IncidentTypeDeviceFailed}
	for _, id := range gpus {
		entry.Impact = append(entry.Impact, gpuImpact(id))
	}

	return entry
}

// gpu returns the selector of the GPU id, as the drain status records it.
func gpu(id string) incidentv1alpha1.EntitySelector {
	return incidentv1alpha1.EntitySelector{Kind: "gpu", Match: id}
}

// createIncident creates the Incident of the node with the entries, and deletes it at the end of the spec.
func createIncident(
	ctx context.Context,
	nodeName string,
	entries ...incidentv1alpha1.IncidentEntry,
) *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Spec:       incidentv1alpha1.IncidentSpec{NodeMeta: nodeMetaOf(ctx, nodeName), Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// nodeMetaOf returns the nodeMeta of the Node name: the UID of the Node, or a unique UID when the Node does not exist.
func nodeMetaOf(ctx context.Context, name string) *incidentv1alpha1.NodeMeta {
	node := &corev1.Node{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, node)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(uniqueName("absent-node-uid"))}
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return &incidentv1alpha1.NodeMeta{Name: name, UID: node.UID}
}

// getIncident reads the Incident from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// updateSpec changes the entries of the Incident, as the incident service does.
func updateSpec(ctx context.Context, name string, change func(spec *incidentv1alpha1.IncidentSpec)) {
	incident := getIncident(ctx, name)
	change(&incident.Spec)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every impact of the Incident, as the incident service does, and keeps each impact.
func resolveAll(ctx context.Context, name string) {
	updateSpec(ctx, name, func(spec *incidentv1alpha1.IncidentSpec) {
		for i := range spec.Incidents {
			for j := range spec.Incidents[i].Impact {
				spec.Incidents[i].Impact[j].Resolved = true
			}
		}
	})
}

// setPaused sets responsePaused of the Incident to paused, as a user does.
func setPaused(ctx context.Context, name string, paused bool) {
	incident := getIncident(ctx, name)
	incident.Spec.ResponsePaused = paused
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// recordQuarantine records the condition Quarantined and the quarantine status, as the quarantine stage does.
func recordQuarantine(
	ctx context.Context,
	name string,
	quarantineStatus *incidentv1alpha1.QuarantineStatus,
	reason string,
) {
	incident := getIncident(ctx, name)
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionQuarantined,
		reason,
		"set by the spec",
	)

	_, err := stage.Record(
		ctx,
		env.Client,
		incident,
		sharedtypes.QuarantineController,
		&incidentv1alpha1.IncidentStatus{Quarantine: quarantineStatus},
		condition,
	)
	Expect(err).NotTo(HaveOccurred())
}

// cordonStatus is the quarantine status of a plan that cordons the node.
var cordonStatus = incidentv1alpha1.QuarantineStatus{
	Plan: &incidentv1alpha1.QuarantinePlan{
		Operation: incidentv1alpha1.QuarantineOperationQuarantine,
		Cordon:    &incidentv1alpha1.Cordon{Enabled: true},
	},
}

// quarantine records the quarantine of the node of the Incident: the quarantine stage cordoned the node.
func quarantine(ctx context.Context, node *corev1.Node) {
	recordQuarantine(ctx, node.Name, cordonStatus.DeepCopy(), incidentv1alpha1.ReasonSucceeded)
}

// endQuarantine records the end of the quarantine of the Incident with the reason, and keeps its quarantine status.
func endQuarantine(ctx context.Context, name, reason string) {
	recordQuarantine(ctx, name, getIncident(ctx, name).Status.Quarantine, reason)
}

// markDeleted deletes the Incident while the finalizer of another owner keeps it, to the spec end.
func markDeleted(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, "example.com/hold")
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		deleted := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		removeFinalizers := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, deleted, removeFinalizers))).To(Succeed())
	})

	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// seedDrain records plan, which started age ago, and the condition Drained with the messages of the drainer.
func seedDrain(
	ctx context.Context,
	name string,
	plan *incidentv1alpha1.DrainPlan,
	age time.Duration,
	reason string,
) {
	incident := getIncident(ctx, name)

	message := "set by the spec"

	switch {
	case reason == incidentv1alpha1.ReasonInProgress:
		message = "Draining " + scopeOf(plan)
	case reason == incidentv1alpha1.ReasonSucceeded:
		message = "Drained " + scopeOf(plan)
	}

	condition := incidentv1alpha1.StageCondition(incident, incidentv1alpha1.ConditionDrained, reason, message)
	incidentStatus := &incidentv1alpha1.IncidentStatus{
		Drain: &incidentv1alpha1.DrainStatus{
			Plan:      plan,
			StartedAt: ptr.To(metav1.NewTime(time.Now().Add(-age))),
		},
	}

	_, err := stage.Record(ctx, env.Client, incident, sharedtypes.DrainerController, incidentStatus, condition)
	Expect(err).NotTo(HaveOccurred())
}

// haveDrainStatus matches a drain status with plan and rule, and the start of its drain.
func haveDrainStatus(plan *incidentv1alpha1.DrainPlan, rule string) OmegaMatcher {
	return And(
		Not(BeNil()),
		HaveField("Plan", Equal(plan)),
		HaveField("Rule", rule),
		HaveField("StartedAt", Not(BeNil())),
	)
}

// drainedOf returns the condition Drained of the Incident, or nil when it has none.
func drainedOf(ctx context.Context, name string) *metav1.Condition {
	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, incidentv1alpha1.ConditionDrained)
}

// drainStatus returns the drain status of the Incident.
func drainStatus(ctx context.Context, name string) *incidentv1alpha1.DrainStatus {
	return getIncident(ctx, name).Status.Drain
}

// drainPlan returns the plan of the drain status of the Incident, or nil.
func drainPlan(ctx context.Context, name string) *incidentv1alpha1.DrainPlan {
	if drain := drainStatus(ctx, name); drain != nil {
		return drain.Plan
	}

	return nil
}

// drainRequestsOf returns the DrainRequests that the Incident name controls.
func drainRequestsOf(ctx context.Context, name string) []incidentv1alpha1.DrainRequest {
	GinkgoHelper()

	listed := &incidentv1alpha1.DrainRequestList{}
	Expect(env.Client.List(ctx, listed, client.InNamespace(requestNamespace))).To(Succeed())

	var drainRequests []incidentv1alpha1.DrainRequest

	for _, drainRequest := range listed.Items {
		owner := metav1.GetControllerOf(&drainRequest)

		controlledByIncident := owner != nil && owner.Kind == incidentv1alpha1.IncidentKind && owner.Name == name
		if controlledByIncident {
			drainRequests = append(drainRequests, drainRequest)
		}
	}

	return drainRequests
}

// incidentRefOf returns the reference of a DrainRequest to the Incident name: the group of the CRDs, the kind Incident.
func incidentRefOf(name string) corev1.TypedObjectReference {
	return corev1.TypedObjectReference{
		APIGroup: ptr.To(incidentv1alpha1.GroupVersion.Group),
		Kind:     incidentv1alpha1.IncidentKind,
		Name:     name,
	}
}

// onlyDrainRequest returns the one DrainRequest that the Incident name controls.
func onlyDrainRequest(ctx context.Context, name string) *incidentv1alpha1.DrainRequest {
	GinkgoHelper()

	drainRequests := drainRequestsOf(ctx, name)
	Expect(drainRequests).To(HaveLen(1), "the Incident %s controls one DrainRequest", name)

	return &drainRequests[0]
}

// setDrainComplete sets the condition DrainComplete of the DrainRequest to status, as a drain plugin does.
// NVSentinel: plugins/slinky-drainer/pkg/controller/drainrequest_controller.go: DrainRequestReconciler.markDrainComplete
func setDrainComplete(ctx context.Context, drainRequest *incidentv1alpha1.DrainRequest, status metav1.ConditionStatus) {
	GinkgoHelper()

	current := &incidentv1alpha1.DrainRequest{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(drainRequest), current)).To(Succeed())

	meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
		Type:    incidentv1alpha1.ConditionDrainComplete,
		Status:  status,
		Reason:  "DrainComplete",
		Message: "set by the spec",
	})
	Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
}

// waitingFor returns the message of the condition Drained while the drain waits for the DrainRequest.
func waitingFor(drainRequest *incidentv1alpha1.DrainRequest) string {
	return "Waiting for the DrainRequest " + requestNamespace + "/" + drainRequest.Name
}

// haveDrained matches a condition Drained with the status, the reason, and a message that contains message.
func haveDrained(status metav1.ConditionStatus, reason, message string) OmegaMatcher {
	return And(
		Not(BeNil()),
		HaveField("Status", status),
		HaveField("Reason", reason),
		HaveField("Message", ContainSubstring(message)),
	)
}

// reconcileOnce runs the drainer once for the Incident name, after its cache has the objects of the API server.
func reconcileOnce(ctx context.Context, reconciler *drainer, name string) (reconcile.Result, error) {
	reconciler.sync(ctx)

	return reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// mustReconcile runs one reconcile that must not fail.
func mustReconcile(ctx context.Context, reconciler *drainer, name string) reconcile.Result {
	GinkgoHelper()

	result, err := reconcileOnce(ctx, reconciler, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}

// planOnce runs the reconcile that plans the drain of the Incident name, checks its write, and returns the plan.
func planOnce(ctx context.Context, reconciler *drainer, name string) *incidentv1alpha1.DrainPlan {
	GinkgoHelper()

	before := getIncident(ctx, name)

	if _, err := reconcileOnce(ctx, reconciler, name); err != nil {
		GinkgoWriter.Printf("The reconcile that plans the drain wrote its plan, and apply failed: %v\n", err)
	}

	planned := getIncident(ctx, name)
	Expect(planned.Status.Drain).NotTo(BeNil(), "the reconcile writes the plan")
	Expect(planned.Status.Drain.Plan).NotTo(BeNil(), "the reconcile writes the plan")
	Expect(meta.FindStatusCondition(planned.Status.Conditions, incidentv1alpha1.ConditionDrained)).To(
		HaveField("ObservedGeneration", before.Generation),
		"the reconcile writes its condition",
	)

	return planned.Status.Drain.Plan
}

// startDrain runs the reconcile that plans a new drain of the Incident name, checks the drain, and returns the plan.
func startDrain(ctx context.Context, reconciler *drainer, name string) *incidentv1alpha1.DrainPlan {
	GinkgoHelper()

	plan := planOnce(ctx, reconciler, name)
	Expect(drainedOf(ctx, name)).To(
		HaveField("Reason", BeElementOf(incidentv1alpha1.ReasonInProgress, incidentv1alpha1.ReasonSucceeded)),
		"the reconcile that plans also applies the plan",
	)

	return plan
}

// catchUp records the condition Quarantined again with the generation of the Incident, as the quarantine stage does.
func catchUp(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	quarantined := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	Expect(quarantined).NotTo(BeNil(), "the Incident has no condition Quarantined")

	condition := *quarantined
	condition.ObservedGeneration = incident.Generation

	_, err := stage.Record(
		ctx,
		env.Client,
		incident,
		sharedtypes.QuarantineController,
		&incidentv1alpha1.IncidentStatus{Quarantine: incident.Status.Quarantine},
		condition,
	)
	Expect(err).NotTo(HaveOccurred())
}

// waitResult is the result of a reconcile of a drain that waits for its pods with no time limit: no requeue.
var waitResult = reconcile.Result{}

// deadlineResult matches the result of a reconcile of a drain that waits for a time limit in about limit.
func deadlineResult(limit time.Duration) gomegatypes.GomegaMatcher {
	return And(HaveField("RequeueAfter", BeNumerically("~", limit, 5*time.Second)), HaveField("Priority", BeNil()))
}

// expectBudgetWait runs one reconcile of a drain whose evictions a PodDisruptionBudget refuses: a short wait, no error.
func expectBudgetWait(ctx context.Context, reconciler *drainer, name string) {
	GinkgoHelper()

	result, err := reconcileOnce(ctx, reconciler, name)
	Expect(err).NotTo(HaveOccurred(), "a refusal of a budget is a wait")
	Expect(result.RequeueAfter).To(And(BeNumerically(">", 0), BeNumerically("<=", budgetRetry)))
	Expect(drainedOf(ctx, name)).To(haveDrained(
		metav1.ConditionFalse,
		incidentv1alpha1.ReasonInProgress,
		"Cannot evict pod as it would violate the pod's disruption budget.",
	), "the condition names the refusal")
}
