package controller

import (
	"context"
	"fmt"
	"maps"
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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// quarantineStage is the field manager of the quarantine stage, with which the specs record the quarantine.
const quarantineStage = "quarantine"

// agent is the reporter that owns the impacts of the specs: namespace/name of its service account.
const agent = "monitors/health-monitor"

// gpuReason is the reason of the GPU faults of the specs.
const gpuReason = "GpuDoubleBitEccError"

// requestNamespace is the namespace of the DrainRequests of the drainers of the specs.
const requestNamespace = "drain-requests"

// names counts the objects that the specs create, so each object has a name of its own.
var names atomic.Int64

// uniqueName returns a name that starts with prefix and that no other object of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// gpuKinds returns the GPU kind of the chart of NVSentinel, for its device plugin and DRA driver.
func gpuKinds() v1alpha1.DeviceKinds {
	return v1alpha1.DeviceKinds{"gpu": {Devices: []v1alpha1.DeviceSource{
		{ResourceNames: []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"}, ReplicaSeparator: "::"},
		{Driver: "gpu.nvidia.com", DeviceClasses: []string{"gpu.nvidia.com"}, EntityValueAttribute: "uuid"},
	}}}
}

// drainer is a Reconciler of the drain stage with its cache, as the controller-manager runs them.
type drainer struct {
	*Reconciler
	// cache is the cache of the drainer, with the options and the indexes of the controller-manager.
	cache cache.Cache
}

// loadPolicies reads the PipelinePolicies once, and compiles their drain sections with kinds, as the drainer starts.
func loadPolicies(ctx context.Context, kinds v1alpha1.DeviceKinds) *pipelinepolicy.Policies {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())
	Expect(evaluator.CompileSections(ctx, policies, kinds)).To(Succeed())

	return policies
}

// newDrainer returns a drainer that starts now, with kinds, and that reads through a cache of production.
func newDrainer(ctx context.Context, kinds v1alpha1.DeviceKinds) *drainer {
	GinkgoHelper()

	return buildDrainer(ctx, kinds, nil)
}

// buildDrainer returns a drainer as newDrainer does, whose reads go through intercept when it is not nil.
func buildDrainer(ctx context.Context, kinds v1alpha1.DeviceKinds, intercept *interceptor.Funcs) *drainer {
	GinkgoHelper()

	policies := loadPolicies(ctx, kinds)
	c := startCache(ctx, policies, kinds)

	reader, err := client.NewWithWatch(env.Config, client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: c}})
	Expect(err).NotTo(HaveOccurred())

	if intercept != nil {
		reader = interceptor.NewClient(reader, *intercept)
	}

	return &drainer{cache: c, Reconciler: NewReconciler(reader, env.Clientset, kinds,
		evaluator.NewNodeDrainEvaluator(policies, reader, env.Clientset, kinds), policies, requestNamespace)}
}

// startCache starts a cache with the options and the indexes of the controller-manager, and stops it at the spec end.
func startCache(ctx context.Context, policies *pipelinepolicy.Policies, kinds v1alpha1.DeviceKinds) cache.Cache {
	GinkgoHelper()

	options := healthcache.Options(policies, nil, nil, kinds)
	options.Scheme = env.Scheme

	c, err := cache.New(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, c, kinds)).To(Succeed())

	for _, kind := range []client.Object{&v1alpha1.Incident{}, &corev1.Node{}, &corev1.Pod{}, &v1alpha1.DrainRequest{}} {
		_, err := c.GetInformer(ctx, kind)
		Expect(err).NotTo(HaveOccurred())
	}

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)
		Expect(c.Start(cacheCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		<-done
	})

	Expect(c.WaitForCacheSync(ctx)).To(BeTrue())

	return c
}

// sync waits until the cache of d has the Incidents, Nodes, pods, DrainRequests and claims as the API server has them.
func (d *drainer) sync(ctx context.Context) {
	GinkgoHelper()

	lists := []func() client.ObjectList{
		func() client.ObjectList { return &v1alpha1.IncidentList{} },
		func() client.ObjectList { return &corev1.NodeList{} },
		func() client.ObjectList { return &corev1.PodList{} },
		func() client.ObjectList { return &v1alpha1.DrainRequestList{} },
	}

	if len(d.kinds) > 0 {
		lists = append(lists, func() client.ObjectList { return &resourcev1.ResourceClaimList{} })
	}

	Eventually(func(g Gomega) {
		for _, list := range lists {
			g.Expect(versions(ctx, g, d.cache, list())).To(Equal(versions(ctx, g, env.Client, list())))
		}
	}).WithContext(ctx).WithTimeout(eventuallyTimeout).WithPolling(pollingInterval).Should(Succeed())
}

// versions lists the objects of list with reader, and returns the resource version of each by namespace and name.
func versions(ctx context.Context, g Gomega, reader client.Reader, list client.ObjectList) map[string]string {
	g.Expect(reader.List(ctx, list)).To(Succeed())

	found := map[string]string{}

	g.Expect(meta.EachListItem(list, func(obj runtime.Object) error {
		o, ok := obj.(client.Object)
		if !ok {
			return fmt.Errorf("%T is not a client.Object", obj)
		}

		found[o.GetNamespace()+"/"+o.GetName()] = o.GetResourceVersion()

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

	if incident, ok := obj.(*v1alpha1.Incident); ok {
		incident.CreationTimestamp = metav1.NewTime(incident.CreationTimestamp.Add(-c.age))
	}

	return nil
}

// newAgedDrainer returns a drainer as newDrainer does, which reads each Incident as created age earlier.
func newAgedDrainer(ctx context.Context, kinds v1alpha1.DeviceKinds, age time.Duration) *drainer {
	GinkgoHelper()

	d := newDrainer(ctx, kinds)
	d.client = agedClient{Client: d.client, age: age}

	return d
}

// startManager runs the drainer in a manager with the cache of production, and stops it at the end of the spec.
func startManager(ctx context.Context, kinds v1alpha1.DeviceKinds) {
	startAgedManager(ctx, kinds, 0)
}

// startAgedManager runs the drainer as startManager does, and the drainer reads each Incident as created age earlier.
func startAgedManager(ctx context.Context, kinds v1alpha1.DeviceKinds, age time.Duration) {
	policies := loadPolicies(ctx, kinds)

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, nil, kinds)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), kinds)).To(Succeed())

	reconciler := NewReconciler(agedClient{Client: mgr.GetClient(), age: age}, env.Clientset, kinds,
		evaluator.NewNodeDrainEvaluator(policies, mgr.GetClient(), env.Clientset, kinds), policies, requestNamespace)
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

// createPolicy creates a PipelinePolicy with rules, deletes it at the end of the spec, and returns its name.
func createPolicy(ctx context.Context, rules ...v1alpha1.PipelineRule) string {
	policy := &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy.Name
}

// nodeMatch returns a match of one Node rule with expression.
func nodeMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// incidentMatch returns a match of one Incident rule with expression.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}

// drainRule returns a rule named drain for every node, with a drain section that moves the pods with podPolicies.
func drainRule(podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return namedDrainRule("drain", nodeMatch("true"), podPolicies...)
}

// namedDrainRule returns a rule named name with match, and a drain section that moves the pods with podPolicies.
func namedDrainRule(name string, match v1alpha1.Match, podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match,
		Drain: &v1alpha1.DrainSection{Enabled: true, Policies: podPolicies}}
}

// stopRule returns a rule named name with priority and match, and a drain section that turns the drain off.
func stopRule(name string, priority int32, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Priority: priority, Match: match,
		Drain: &v1alpha1.DrainSection{Enabled: false}}
}

// evictPolicy creates a PipelinePolicy that evicts every pod of every node, and returns the name of its rule.
func evictPolicy(ctx context.Context) string {
	return v1alpha1.RuleSetName(createPolicy(ctx, drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict})),
		"drain")
}

// evictPlan returns the plan of evictPolicy for a failure of the type: the devices, or the whole node with no device.
func evictPlan(failureType v1alpha1.IncidentType, devices ...v1alpha1.EntitySelector) *v1alpha1.DrainPlan {
	return &v1alpha1.DrainPlan{Type: failureType, Devices: devices,
		Policies: []v1alpha1.PodPolicy{{Mode: v1alpha1.DrainModeEvict}}}
}

// timeoutPlan returns the plan of a rule with timeoutPolicy for every pod, for a failure of the whole node.
func timeoutPlan(timeout time.Duration) *v1alpha1.DrainPlan {
	return &v1alpha1.DrainPlan{Type: v1alpha1.IncidentTypeNodeFailed,
		Policies: []v1alpha1.PodPolicy{timeoutPolicy(nil, timeout)}}
}

// timeoutPolicy returns a pod policy that deletes the selected pods after timeout.
func timeoutPolicy(selector *metav1.LabelSelector, timeout time.Duration) v1alpha1.PodPolicy {
	return v1alpha1.PodPolicy{PodSelector: selector, Mode: v1alpha1.DrainModeDeleteAfterTimeout,
		Timeout: &metav1.Duration{Duration: timeout}}
}

// labelled returns a selector of the pods with the label key=value.
func labelled(key, value string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{key: value}}
}

// createNode creates a Node with labels and the hostname label, and deletes it at the end of the spec.
func createNode(ctx context.Context, labels map[string]string) *corev1.Node {
	name := uniqueName("node")
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name,
		Labels: map[string]string{corev1.LabelHostname: name}}}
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

// onGPU gives the pod one GPU of the NVIDIA device plugin, and the device annotation that lists the GPU as gpu.
func onGPU(gpu string) podOption {
	return func(pod *corev1.Pod) {
		pod.Annotations = map[string]string{devices.PodDeviceAnnotationName: `{"devices":{"nvidia.com/gpu":["` + gpu +
			`"]}}`}
		pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	}
}

// ownedBy gives the pod a controller of the kind.
func ownedBy(apiVersion, kind string) podOption {
	return func(pod *corev1.Pod) {
		pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: apiVersion, Kind: kind, Name: "owner",
			UID: "owner-uid", Controller: new(true)}}
	}
}

// createPod creates a pod of the node, and force-deletes it at the end of the spec.
func createPod(ctx context.Context, namespace, name, nodeName string, options ...podOption) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: corev1.PodSpec{NodeName: nodeName,
			Containers: []corev1.Container{{Name: "worker", Image: "busybox"}}},
	}

	for _, option := range options {
		option(pod)
	}

	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(endPod, namespace, name)

	return pod
}

// setPodStatus sets the phase and the condition Ready of the pod, or no condition Ready for a zero readySince.
func setPodStatus(ctx context.Context, pod *corev1.Pod, phase corev1.PodPhase, ready corev1.ConditionStatus,
	readySince time.Time) {
	current := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(pod), current)).To(Succeed())

	current.Status.Phase = phase
	current.Status.Conditions = nil

	if !readySince.IsZero() {
		current.Status.Conditions = []corev1.PodCondition{{
			Type: corev1.PodReady, Status: ready, LastTransitionTime: metav1.NewTime(readySince),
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
	err := env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
		metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
	if !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred())
	}
}

// deletePod deletes the pod with a grace period of seconds, as an eviction does, and returns the deleted pod.
func deletePod(ctx context.Context, namespace, name string, seconds int64) *corev1.Pod {
	GinkgoHelper()

	Expect(env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
		metav1.DeleteOptions{GracePeriodSeconds: new(seconds)})).To(Succeed())

	terminating := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, terminating)).To(Succeed())
	Expect(terminating.DeletionTimestamp).NotTo(BeNil())

	return terminating
}

// waitPast waits until the deleted pod is past its deletion time and its grace period of seconds.
func waitPast(pod *corev1.Pod, seconds int64) {
	GinkgoHelper()

	deadline := pod.DeletionTimestamp.Add(time.Duration(seconds) * time.Second)
	Eventually(func() bool { return time.Now().After(deadline) }).Should(BeTrue())
}

// evicted reports whether the drainer evicted or deleted the pod: it is gone, or it has a deletion time.
func evicted(ctx context.Context, namespace, name string) bool {
	pod := &corev1.Pod{}

	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)
	if apierrors.IsNotFound(err) {
		return true
	}

	Expect(err).NotTo(HaveOccurred())

	return pod.DeletionTimestamp != nil
}

// gone reports whether the pod is gone, as after a forced deletion.
func gone(ctx context.Context, namespace, name string) bool {
	err := env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &corev1.Pod{})
	if apierrors.IsNotFound(err) {
		return true
	}

	Expect(err).NotTo(HaveOccurred())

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
		ObservedGeneration: budget.Generation, DisruptionsAllowed: 0, CurrentHealthy: 1, DesiredHealthy: 1,
		ExpectedPods: 1,
	}
	Expect(env.Client.Status().Update(ctx, budget)).To(Succeed())

	unblock := func() {
		Expect(client.IgnoreNotFound(env.Client.Delete(context.Background(), budget))).To(Succeed())
	}
	DeferCleanup(unblock)

	return unblock
}

// nodeFailure returns an open failure of the node, whose recovery is a reboot.
func nodeFailure(node string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{
		Type:     v1alpha1.IncidentTypeNodeFailed,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
		Impact: []v1alpha1.Impact{{
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
			Reason:         "DeviceFellOffBus",
			Agent:          agent,
		}},
	}
}

// gpuImpact returns the open impact on the GPU id of a failure whose recovery is a reset of the GPU.
func gpuImpact(id string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Entity:         v1alpha1.EntityOf(gpu(id)),
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
		Reason:         gpuReason,
		Agent:          agent,
	}
}

// gpuFailure returns the open failure of the GPUs, which the incident service aggregates in one entry.
func gpuFailure(gpus ...string) v1alpha1.IncidentEntry {
	entry := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed}
	for _, id := range gpus {
		entry.Impact = append(entry.Impact, gpuImpact(id))
	}

	return entry
}

// gpu returns the selector of the GPU gpu, as the drain section records it.
func gpu(id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "gpu", Match: id}
}

// createIncident creates the Incident of the node with the failures, and deletes it at the end of the spec.
func createIncident(ctx context.Context, node string, failures ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: node},
		Spec:       v1alpha1.IncidentSpec{NodeMeta: nodeMetaOf(ctx, node), Incidents: failures},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
}

// nodeMetaOf returns the nodeMeta of the Node name: the UID of the Node, or a unique UID when the Node does not exist.
func nodeMetaOf(ctx context.Context, name string) *v1alpha1.NodeMeta {
	node := &corev1.Node{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, node)
	if apierrors.IsNotFound(err) {
		return &v1alpha1.NodeMeta{Name: name, UID: types.UID(uniqueName("absent-node-uid"))}
	}

	Expect(err).NotTo(HaveOccurred())

	return &v1alpha1.NodeMeta{Name: name, UID: node.UID}
}

// getIncident reads the Incident from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// updateSpec changes the failures of the Incident, as the incident service does.
func updateSpec(ctx context.Context, name string, change func(spec *v1alpha1.IncidentSpec)) {
	incident := getIncident(ctx, name)
	change(&incident.Spec)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every impact of the Incident, as the incident service does, and keeps each impact.
func resolveAll(ctx context.Context, name string) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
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

// recordQuarantine records the condition Quarantined and the quarantine section q, as the quarantine stage does.
func recordQuarantine(ctx context.Context, name string, q *v1alpha1.QuarantineStatus,
	status metav1.ConditionStatus, reason string) {
	incident := getIncident(ctx, name)
	condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec")
	_, err := stage.Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{Quarantine: q},
		condition)
	Expect(err).NotTo(HaveOccurred())
}

// cordonSection is the quarantine section of a plan that cordons the node.
var cordonSection = v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
	Operation: v1alpha1.QuarantineOperationQuarantine, Cordon: &v1alpha1.Cordon{}}}

// quarantine records the quarantine of the node of the Incident: the quarantine stage cordoned the node.
func quarantine(ctx context.Context, node *corev1.Node) {
	recordQuarantine(ctx, node.Name, cordonSection.DeepCopy(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
}

// endQuarantine records the end of the quarantine of the Incident with the reason, and keeps its quarantine section.
func endQuarantine(ctx context.Context, name, reason string) {
	recordQuarantine(ctx, name, getIncident(ctx, name).Status.Quarantine, metav1.ConditionFalse, reason)
}

// markDeleted deletes the Incident while the finalizer of the node condition controller keeps it, to the spec end.
func markDeleted(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
	})

	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// seedDrain records plan and the condition Drained, with the messages of the drainer, as before a restart.
func seedDrain(ctx context.Context, name string, plan *v1alpha1.DrainPlan, status metav1.ConditionStatus,
	reason string) {
	incident := getIncident(ctx, name)

	message := "set by the spec"

	switch {
	case reason == v1alpha1.ReasonInProgress:
		message = "Draining " + scopeOf(plan)
	case reason == v1alpha1.ReasonSucceeded:
		message = "Drained " + scopeOf(plan)
	}

	condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, message)
	_, err := stage.Record(ctx, env.Client, incident, Name, &v1alpha1.IncidentStatus{
		Drain: &v1alpha1.DrainStatus{Plan: plan, ObservedGeneration: incident.Generation}}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// drainedOf returns the condition Drained of the Incident, or nil when it has none.
func drainedOf(ctx context.Context, name string) *metav1.Condition {
	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionDrained)
}

// drainSection returns the drain section of the Incident.
func drainSection(ctx context.Context, name string) *v1alpha1.DrainStatus {
	return getIncident(ctx, name).Status.Drain
}

// drainPlan returns the plan of the drain section of the Incident, or nil.
func drainPlan(ctx context.Context, name string) *v1alpha1.DrainPlan {
	if drain := drainSection(ctx, name); drain != nil {
		return drain.Plan
	}

	return nil
}

// drainRequestsOf returns the DrainRequests that the Incident name controls.
func drainRequestsOf(ctx context.Context, name string) []v1alpha1.DrainRequest {
	GinkgoHelper()

	list := &v1alpha1.DrainRequestList{}
	Expect(env.Client.List(ctx, list, client.InNamespace(requestNamespace))).To(Succeed())

	var requests []v1alpha1.DrainRequest

	for _, request := range list.Items {
		if owner := metav1.GetControllerOf(&request); owner != nil && owner.Kind == "Incident" && owner.Name == name {
			requests = append(requests, request)
		}
	}

	return requests
}

// onlyDrainRequest returns the one DrainRequest that the Incident name controls.
func onlyDrainRequest(ctx context.Context, name string) *v1alpha1.DrainRequest {
	GinkgoHelper()

	requests := drainRequestsOf(ctx, name)
	Expect(requests).To(HaveLen(1), "the Incident %s controls one DrainRequest", name)

	return &requests[0]
}

// setDrainComplete sets the condition DrainComplete of the DrainRequest to status, as a drain plugin does.
// NVSentinel: plugins/slinky-drainer/pkg/controller/drainrequest_controller.go: DrainRequestReconciler.markDrainComplete
func setDrainComplete(ctx context.Context, request *v1alpha1.DrainRequest, status metav1.ConditionStatus) {
	GinkgoHelper()

	current := &v1alpha1.DrainRequest{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(request), current)).To(Succeed())

	meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionDrainComplete,
		Status: status, Reason: "DrainComplete", Message: "set by the spec"})
	Expect(env.Client.Status().Update(ctx, current)).To(Succeed())
}

// waitingFor returns the message of the condition Drained while the drain waits for the DrainRequest.
func waitingFor(request *v1alpha1.DrainRequest) string {
	return "Waiting for the DrainRequest " + requestNamespace + "/" + request.Name
}

// haveDrained matches a condition Drained with the status, the reason, and a message that contains message.
func haveDrained(status metav1.ConditionStatus, reason, message string) OmegaMatcher {
	return And(Not(BeNil()), HaveField("Status", status), HaveField("Reason", reason),
		HaveField("Message", ContainSubstring(message)))
}

// pass runs one pass of the drainer for the Incident name, after its cache has the objects of the API server.
func pass(ctx context.Context, d *drainer, name string) (reconcile.Result, error) {
	d.sync(ctx)

	return d.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// mustPass runs one pass that must not fail.
func mustPass(ctx context.Context, d *drainer, name string) reconcile.Result {
	GinkgoHelper()

	result, err := pass(ctx, d, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}

// planOnce runs the pass that plans the drain of the Incident name, checks its write, and returns the plan.
func planOnce(ctx context.Context, d *drainer, name string) *v1alpha1.DrainPlan {
	GinkgoHelper()

	before := getIncident(ctx, name)

	if _, err := pass(ctx, d, name); err != nil {
		GinkgoWriter.Printf("The pass that plans the drain wrote its plan, and apply failed: %v\n", err)
	}

	planned := getIncident(ctx, name)
	Expect(planned.Status.Drain).NotTo(BeNil(), "the pass writes the plan")
	Expect(planned.Status.Drain.Plan).NotTo(BeNil(), "the pass writes the plan")
	Expect(planned.Status.Drain.ObservedGeneration).To(Equal(before.Generation),
		"the plan has the generation of the Incident")
	Expect(meta.FindStatusCondition(planned.Status.Conditions, v1alpha1.ConditionDrained)).To(
		HaveField("ObservedGeneration", before.Generation), "the pass writes its condition")

	return planned.Status.Drain.Plan
}

// startDrain runs the pass that plans a new drain of the Incident name, checks the drain, and returns the plan.
func startDrain(ctx context.Context, d *drainer, name string) *v1alpha1.DrainPlan {
	GinkgoHelper()

	plan := planOnce(ctx, d, name)
	Expect(drainedOf(ctx, name)).To(HaveField("Reason", BeElementOf(v1alpha1.ReasonInProgress,
		v1alpha1.ReasonSucceeded)), "the pass that plans also applies the plan")

	return plan
}

// catchUp records the condition Quarantined again with the generation of the Incident, as the quarantine stage does.
func catchUp(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	condition := stage.CurrentCondition(incident, v1alpha1.ConditionQuarantined)
	condition.ObservedGeneration = incident.Generation

	_, err := stage.Record(ctx, env.Client, incident, quarantineStage,
		&v1alpha1.IncidentStatus{Quarantine: incident.Status.Quarantine}, condition)
	Expect(err).NotTo(HaveOccurred())
}

// waitResult is the result of a pass of a drain that waits for its pods with no time limit: no requeue.
var waitResult = reconcile.Result{}

// deadlineResult matches the result of a pass of a drain that waits for a time limit in about limit.
func deadlineResult(limit time.Duration) gomegatypes.GomegaMatcher {
	return And(HaveField("RequeueAfter", BeNumerically("~", limit, 5*time.Second)), HaveField("Priority", BeNil()))
}

// expectRefusedEviction runs one pass of a drain whose eviction the API server refuses with 429, and checks the error.
func expectRefusedEviction(ctx context.Context, d *drainer, name string) {
	GinkgoHelper()

	_, err := pass(ctx, d, name)
	Expect(err).To(MatchError(ContainSubstring("failed to request the evictions")))
	Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "error: %v", err)
}
