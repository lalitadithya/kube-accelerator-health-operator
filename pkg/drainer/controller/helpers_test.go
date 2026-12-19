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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// quarantineStage is the field manager of the quarantine stage, as its controller names it. The specs record the
// quarantine as it does.
const quarantineStage = "quarantine"

// names counts the objects that the specs create, so each object has a name of its own.
var names atomic.Int64

// uniqueName returns a name that starts with prefix and that no other object of the suite has.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, names.Add(1))
}

// gpuKinds are the device kinds of the default configuration of the pod device mapper of NVSentinel: the GPUs of the
// device plugin of NVIDIA and of its DRA driver.
func gpuKinds() devices.Kinds {
	return devices.Kinds{"GPU": {Devices: []devices.Device{
		{ResourceNames: []string{"nvidia.com/gpu", "nvidia.com/pgpu", "nvidia.com/gpu.shared"}, ReplicaSeparator: "::"},
		{Driver: "gpu.nvidia.com", DeviceClasses: []string{"gpu.nvidia.com"}, EntityValueAttribute: "uuid"},
	}}}
}

// cachedClient returns a client that reads the Incidents from the cache of the suite, and writes them to the API
// server. The client of the manager of the drainer does the same with its cache.
func cachedClient() client.Client {
	GinkgoHelper()

	c, err := client.New(env.Config, client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: incidentCache}})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// loadPolicies reads the PipelinePolicies once, and compiles their drain sections, as the drainer does when it starts.
func loadPolicies(ctx context.Context) (*pipelinepolicy.Policies, *evaluator.Sections) {
	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	sections, err := evaluator.CompileSections(ctx, policies)
	Expect(err).NotTo(HaveOccurred())

	return policies, sections
}

// newDrainer returns a drainer that starts now, as after a restart. It reads the PipelinePolicies once. It reads the
// pods and the nodes from the API server, so each read sees the last write. kinds are the device kinds of the pod
// device mapper.
func newDrainer(ctx context.Context, kinds devices.Kinds) *Reconciler {
	policies, sections := loadPolicies(ctx)
	podInformers := informers.NewInformers(env.Client, env.Clientset, kinds)

	return NewReconciler(cachedClient(), podInformers, evaluator.NewNodeDrainEvaluator(policies, sections,
		podInformers))
}

// startManager runs the drainer in a manager with the cache of production, and stops it at the end of the spec.
func startManager(ctx context.Context, kinds devices.Kinds) {
	policies, sections := loadPolicies(ctx)

	options := env.ManagerOptions()
	options.Cache = CacheOptions(sections)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(informers.SetupIndexes(ctx, mgr.GetFieldIndexer())).To(Succeed())

	podInformers := informers.NewInformers(mgr.GetCache(), env.Clientset, kinds)
	reconciler := NewReconciler(mgr.GetClient(), podInformers,
		evaluator.NewNodeDrainEvaluator(policies, sections, podInformers))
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

// createPolicy creates a PipelinePolicy with rules, deletes it at the end of the spec, and returns its name. A drainer
// reads every PipelinePolicy when it starts, so each spec deletes its own before the next spec starts a drainer.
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

// drainRule returns a rule named drain that matches every node, with a drain section that moves the pods with
// podPolicies.
func drainRule(podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return namedDrainRule("drain", nodeMatch("true"), podPolicies...)
}

// namedDrainRule returns a rule named name with match, and a drain section that moves the pods with podPolicies.
func namedDrainRule(name string, match v1alpha1.Match, podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match,
		Drain: &v1alpha1.DrainSection{Enabled: true, Policies: podPolicies}}
}

// withPriority gives the rule the priority.
func withPriority(rule v1alpha1.PipelineRule, priority int32) v1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// stopRule returns a rule named name with priority and match, and a drain section that turns the drain off. It is the
// stop rule set of NVSentinel.
func stopRule(name string, priority int32, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Priority: priority, Match: match,
		Drain: &v1alpha1.DrainSection{Enabled: false}}
}

// evictPolicy creates a PipelinePolicy that evicts every pod of every node, and returns the name of its rule.
func evictPolicy(ctx context.Context) string {
	return v1alpha1.RuleSetName(createPolicy(ctx, drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict})),
		"drain")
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

// createNode creates a Node with labels and the hostname label that the kubelet sets. It deletes the Node at the end
// of the spec.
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

// createNamespace creates a namespace with a unique name. envtest runs no namespace controller, so the namespace and
// its objects stay after the spec; their names are unique, so no other spec reads them.
func createNamespace(ctx context.Context) string {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("ns")}}
	Expect(env.Client.Create(ctx, namespace)).To(Succeed())

	return namespace.Name
}

// podOption sets a field of a pod of createPod.
type podOption func(*corev1.Pod)

// withLabels sets the labels of the pod.
func withLabels(labels map[string]string) podOption {
	return func(pod *corev1.Pod) { pod.Labels = labels }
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

// createPod creates a pod bound to the node, and force-deletes it at the end of the spec. envtest runs no kubelet,
// so the pod stays Pending until a spec sets its status.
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

// setPodStatus sets the phase of the pod and its condition Ready, as the kubelet reports them. A zero readySince
// leaves the pod with no condition Ready.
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

// endPod deletes the pod with no grace period, as the kubelet does when the containers of a deleted pod end. It
// ignores a pod that is gone.
func endPod(ctx context.Context, namespace, name string) {
	err := env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
		metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
	if !apierrors.IsNotFound(err) {
		Expect(err).NotTo(HaveOccurred())
	}
}

// evicted reports whether the drainer evicted or deleted the pod: it is gone, or it terminates. envtest runs no
// kubelet, so an evicted pod stays in termination until a spec ends it.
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

// blockEvictions creates a PodDisruptionBudget for the one ready pod with the label key=value. It returns a function
// that deletes the budget. envtest runs no disruption controller, so the spec writes the status, with
// `disruptionsAllowed` 0. The API server then refuses each eviction of the pod at once, with 429. With no status, the
// API server answers with a Retry-After of 10 seconds, and client-go waits.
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
		Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "DeviceFellOffBus",
		Impact: []v1alpha1.Impact{{
			Selector:       v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
			Reasons:        []string{"DeviceFellOffBus"},
		}},
	}
}

// gpuImpact returns the impact on the GPU gpu of a failure whose recovery is a reset of the GPU.
func gpuImpact(gpu string) v1alpha1.Impact {
	return v1alpha1.Impact{
		Selector:       v1alpha1.EntitySelector{Kind: "GPU", Match: gpu},
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
		Reasons:        []string{"GpuDoubleBitEccError"},
	}
}

// gpuFailure returns the open failure of the GPUs, as the incident service aggregates the failures of devices in one
// entry.
func gpuFailure(gpus ...string) v1alpha1.IncidentEntry {
	entry := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
		Message: "GpuDoubleBitEccError"}
	for _, gpu := range gpus {
		entry.Impact = append(entry.Impact, gpuImpact(gpu))
	}

	return entry
}

// gpu returns the selector of the GPU gpu, as the drain section records it.
func gpu(id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "GPU", Match: id}
}

// createIncident creates the Incident of the node with the failures, as the incident service does, and deletes it at
// the end of the spec.
func createIncident(ctx context.Context, node string, failures ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: node},
		Spec:       v1alpha1.IncidentSpec{Incidents: failures},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return incident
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

// resolveAll resolves every failure of the Incident, as the incident service does when the reporters resolve them.
// Each resolved failure keeps its impact.
func resolveAll(ctx context.Context, name string) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		for i := range spec.Incidents {
			spec.Incidents[i].Status = metav1.ConditionFalse
		}
	})
}

// recordQuarantine records the condition Quarantined of the Incident, with the quarantine section q, as the
// quarantine stage does.
func recordQuarantine(ctx context.Context, name string, q *v1alpha1.QuarantineStatus,
	status metav1.ConditionStatus, reason string) {
	incident := getIncident(ctx, name)
	condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec")
	_, err := stage.Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{Quarantine: q},
		condition)
	Expect(err).NotTo(HaveOccurred())
}

// quarantine records the quarantine of the node of the Incident: the quarantine stage cordoned the node.
func quarantine(ctx context.Context, node *corev1.Node) {
	recordQuarantine(ctx, node.Name, &v1alpha1.QuarantineStatus{Cordoned: true},
		metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
}

// endQuarantine records the end of the quarantine of the Incident with the reason, and keeps its quarantine section.
func endQuarantine(ctx context.Context, name, reason string) {
	recordQuarantine(ctx, name, getIncident(ctx, name).Status.Quarantine, metav1.ConditionFalse, reason)
}

// markDeleted deletes the Incident named name while the finalizer of the quarantine stage keeps it, as for a
// quarantine that holds. The finalizer goes at the end of the spec, so the cleanup of the Incident can delete it.
func markDeleted(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.QuarantineFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
	})

	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
}

// seedDrain records the drain section and the condition Drained, as a drainer recorded them before a restart. The
// condition has the message of the drainer for InProgress, and for the end of a drain. So a pass with no change does
// not record the condition again.
func seedDrain(ctx context.Context, name string, drain *v1alpha1.DrainStatus, status metav1.ConditionStatus,
	reason string) {
	incident := getIncident(ctx, name)

	message := "set by the spec"

	switch {
	case reason == v1alpha1.ReasonInProgress:
		message = running(incident, drain).Message
	case reason == v1alpha1.ReasonSucceeded:
		message = drained(incident, drain).Message
	}

	condition := v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, message)
	_, err := stage.Record(ctx, env.Client, incident, Name, &v1alpha1.IncidentStatus{Drain: drain}, condition)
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

// haveDrained matches a condition Drained with the status, the reason, and a message that contains message.
func haveDrained(status metav1.ConditionStatus, reason, message string) OmegaMatcher {
	return And(Not(BeNil()), HaveField("Status", status), HaveField("Reason", reason),
		HaveField("Message", ContainSubstring(message)))
}

// waitForCache waits until the cache of the suite has the Incident as the API server has it. Then a check that reads
// the cache sees the Incident of the pass.
func waitForCache(ctx context.Context, incident *v1alpha1.Incident) {
	Eventually(func(g Gomega) {
		cached := &v1alpha1.Incident{}
		g.Expect(incidentCache.Get(ctx, client.ObjectKeyFromObject(incident), cached)).To(Succeed())
		g.Expect(cached.ResourceVersion).To(Equal(incident.ResourceVersion))
	}).WithContext(ctx).Should(Succeed())
}

// runPass runs the steps of one pass of the drainer on incident, which can be older than the Incident of the cache. It
// is the block of Reconcile after the read of the Incident. The steps get the part of incident that the cache keeps.
func runPass(ctx context.Context, r *Reconciler, incident *v1alpha1.Incident) (reconcile.Result, error) {
	incident = cachedIncident(incident.DeepCopy())

	proceed, err := r.checkPreconditions(ctx, incident)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	decision, err := r.decide(ctx, incident)
	if err != nil {
		return reconcile.Result{}, err
	}

	if decisionChanged(incident, decision) || decision.failure != nil {
		return reconcile.Result{}, r.persistDecision(ctx, incident, decision)
	}

	condition, requeueAfter, err := r.execute(ctx, incident, decision)

	if stage.ConditionChanged(incident, condition) {
		if err := r.persistCondition(ctx, incident, condition); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, err
}

// pass runs one pass of the drainer for the Incident name, as the controller does, after the cache has the Incident
// of the API server.
func pass(ctx context.Context, r *Reconciler, name string) (reconcile.Result, error) {
	waitForCache(ctx, getIncident(ctx, name))

	return r.Reconcile(ctx, stage.IncidentRequest(name))
}

// mustPass runs one pass that must not fail.
func mustPass(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	result, err := pass(ctx, r, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}

// decideOnce runs the pass that decides the drain of the Incident name, and returns the decision. The pass records
// the drain section with the generation of the Incident, and the condition Drained of the decision in the same write:
// InProgress for a drain that starts.
func decideOnce(ctx context.Context, r *Reconciler, name string) *v1alpha1.DrainStatus {
	GinkgoHelper()

	before := getIncident(ctx, name)

	Expect(mustPass(ctx, r, name)).To(Equal(reconcile.Result{}), "a pass that decides asks for no requeue")

	decided := getIncident(ctx, name)
	Expect(decided.Status.Drain).NotTo(BeNil(), "the pass records the decision")
	Expect(decided.Status.Drain.ObservedGeneration).To(Equal(before.Generation),
		"the decision has the generation of the Incident")
	Expect(meta.FindStatusCondition(decided.Status.Conditions, v1alpha1.ConditionDrained)).To(
		HaveField("ObservedGeneration", before.Generation), "the decision records its condition")

	return decided.Status.Drain
}

// startDrain runs the pass that starts a new drain of the Incident name, and returns the decision. The pass decides
// the drain and its start, and records the condition InProgress with the decision. Each later pass runs one step of
// the drain.
func startDrain(ctx context.Context, r *Reconciler, name string) *v1alpha1.DrainStatus {
	GinkgoHelper()

	decision := decideOnce(ctx, r, name)
	Expect(decision.StartTime).NotTo(BeNil(), "a new drain has a start")
	Expect(drainedOf(ctx, name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, "Draining "))

	return decision
}

// catchUp records the condition Quarantined again with the generation of the Incident. The quarantine stage does so
// after a change of the spec that does not change the quarantine.
func catchUp(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, quarantineStage,
		&v1alpha1.IncidentStatus{Quarantine: incident.Status.Quarantine},
		stage.CurrentCondition(incident, v1alpha1.ConditionQuarantined))
	Expect(err).NotTo(HaveOccurred())
}

// waitResult is the result of a pass of a drain that runs and waits for its pods with no time limit.
// The format: a change of a pod queues the next pass, in place of a poll every 30 s in the low priority.
var waitResult = reconcile.Result{}

// deadlineResult matches the result of a pass of a drain that runs and waits for a time limit in about limit: the time
// when a deleted pod counts as stuck, or the timeout of DeleteAfterTimeout. No change of a pod marks such a limit.
func deadlineResult(limit time.Duration) gomegatypes.GomegaMatcher {
	return And(HaveField("RequeueAfter", BeNumerically("~", limit, 5*time.Second)), HaveField("Priority", BeNil()))
}

// expectRefusedEviction runs one pass of a drain whose eviction the API server refuses with 429, as for a
// PodDisruptionBudget. The pass fails, and the rate limiter of the controller runs it again.
func expectRefusedEviction(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	_, err := pass(ctx, r, name)
	Expect(err).To(MatchError(ContainSubstring("failed immediate eviction")))
	Expect(apierrors.IsTooManyRequests(err)).To(BeTrue(), "error: %v", err)
}
