package controller

import (
	"context"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	logcollectorpod "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/pod"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// namespace is the namespace of the pods of the specs, where the chart lets the controller create pods.
const namespace = sharedtypes.ReleaseNamespace

// agent is the agent of the impacts of the specs: the namespace/name of its service account.
const agent = "monitors/health-monitor"

// xidError is the reason of the impacts of the specs.
const xidError = "XidError"

// podFile is a pod file that sets each field that the stage sets, with other values, and a label of its own.
const podFile = `apiVersion: v1
kind: Pod
metadata:
  name: from-the-file
  namespace: kube-system
  labels:
    app: log-collector
  ownerReferences:
  - apiVersion: v1
    kind: ConfigMap
    name: owner
    uid: owner-uid
    controller: true
spec:
  nodeName: another-node
  activeDeadlineSeconds: 3600
  restartPolicy: Never
  containers:
  - name: collector
    image: busybox:1.36
`

// refusedPodFile is a pod file that decodes, and whose create the API server refuses: no PriorityClass has its name.
const refusedPodFile = `apiVersion: v1
kind: Pod
spec:
  priorityClassName: absent-priority-class
  containers:
  - name: collector
    image: busybox:1.36
`

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// collectRule returns a rule for every entry, whose log collection policy turns the collection on when enabled.
func collectRule(enabled bool) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:          "logs",
		Match:         matchAll(),
		LogCollection: &incidentv1alpha1.LogCollectionPolicy{Enabled: enabled},
	}
}

// matchAll matches every entry.
func matchAll() incidentv1alpha1.Match {
	return incidentv1alpha1.Match{
		Any: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindIncident, Expression: "true"}},
	}
}

// loadPolicies creates a PipelinePolicy with rules, loads the policies and their breakers, and deletes the policy.
func loadPolicies(ctx context.Context, rules ...incidentv1alpha1.PipelineRule) *pipelinepolicy.Policies {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(env.Client.Delete(ctx, policy)).To(Succeed())
	Expect(err).NotTo(HaveOccurred())

	loadBreakers(ctx, policies)

	return policies
}

// loadBreakers loads the circuit breakers of policies, as the leader of the controller-manager does at its start.
func loadBreakers(ctx context.Context, policies *pipelinepolicy.Policies) {
	GinkgoHelper()

	Expect(breaker.Load(ctx, breakerConfig(policies, suiteCache))).To(Succeed())
}

// breakerConfig returns the input of the load of the circuit breakers of policies, which counts the Nodes of cache.
func breakerConfig(policies *pipelinepolicy.Policies, cache ctrlcache.Cache) breaker.Config {
	return breaker.Config{
		Policies:   policies,
		ConfigMaps: env.Clientset.CoreV1().ConfigMaps(namespace),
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
					Namespace: namespace,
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
			Namespace: namespace,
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
	key := client.ObjectKey{Namespace: namespace, Name: breaker.ConfigMapName(rule)}
	Expect(env.Client.Get(ctx, key, configMap)).To(Succeed())

	configMap.Data[breaker.StateKey] = string(state)
	Expect(env.Client.Update(ctx, configMap)).To(Succeed())
}

// loadPodFile writes file to a file, and reads it as the controller-manager does at its start.
func loadPodFile(file string) *corev1.Pod {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "pod.yaml")
	Expect(os.WriteFile(path, []byte(file), 0o600)).To(Succeed())

	pod, err := logcollectorpod.Load(path)
	Expect(err).NotTo(HaveOccurred())

	return pod
}

// newCollector returns a log collection stage with policies and file, which reads the suite cache, and its clock.
func newCollector(policies *pipelinepolicy.Policies, file string) (*Reconciler, *testingclock.FakePassiveClock) {
	GinkgoHelper()

	kubeClient, err := client.New(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: suiteCache},
	})
	Expect(err).NotTo(HaveOccurred())

	fakeClock := testingclock.NewFakePassiveClock(time.Now())

	return NewReconciler(kubeClient, policies, loadPodFile(file), namespace, fakeClock), fakeClock
}

// startManager runs the logcollector controller with policies in a manager with the chart RBAC until the spec ends.
func startManager(ctx context.Context, policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, &readiness.Criteria{}, nil)

	mgr, err := env.NewManager(options, serviceAccount)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).Error().NotTo(HaveOccurred())

	reconciler := NewReconciler(
		mgr.GetClient(),
		policies,
		loadPodFile(podFile),
		namespace,
		testingclock.NewFakePassiveClock(time.Now()),
	)

	breaker.Reset()
	Expect(mgr.Add(&breaker.Loader{Config: breakerConfig(policies, mgr.GetCache())})).To(Succeed())
	Expect(reconciler.SetupWithManager(mgr)).To(Succeed())

	managerCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(managerCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})
}

// drainedNode creates a Node and its Incident with the entries of entriesOf, drained at its generation.
func drainedNode(ctx context.Context, entriesOf func(nodeName string) []incidentv1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name)
	createIncident(ctx, name, entriesOf(name)...)
	recordDrain(ctx, name, incidentv1alpha1.ReasonSucceeded)

	return name
}

// createNode creates the Node named name, and deletes it after the spec.
func createNode(ctx context.Context, name string) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})
}

// deleteNode deletes the Node named name, and waits until the suite cache has no such Node.
func deleteNode(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	Eventually(func() bool {
		return apierrors.IsNotFound(suiteCache.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))
	}).Should(BeTrue())
}

// createIncident creates the Incident of the Node named name with entries, and deletes it and its pods at the end.
func createIncident(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	incident := &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.IncidentSpec{
			Incidents: entries,
			NodeMeta:  &incidentv1alpha1.NodeMeta{Name: name, UID: node.UID},
		},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, pod := range podsOf(ctx, name) {
			deletePod(ctx, pod.Name)
		}

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})
}

// nodeEntries are the unresolved entries of the node nodeName, whose recovery ladder reboots the node.
func nodeEntries(nodeName string) []incidentv1alpha1.IncidentEntry {
	return []incidentv1alpha1.IncidentEntry{nodeEntry(nodeName)}
}

// nodeEntry is the NodeFailed entry of the node nodeName, with one unresolved impact whose ladder reboots the node.
func nodeEntry(nodeName string) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName},
		Impact: []incidentv1alpha1.Impact{{
			Reason:         xidError,
			Agent:          agent,
			Revision:       1,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
		}},
	}
}

// gpuEntry is the DeviceFailed entry with one unresolved impact for each GPU of ids, whose ladder resets the GPU.
func gpuEntry(ids ...string) incidentv1alpha1.IncidentEntry {
	entry := incidentv1alpha1.IncidentEntry{Type: incidentv1alpha1.IncidentTypeDeviceFailed}
	for _, id := range ids {
		entry.Impact = append(entry.Impact, incidentv1alpha1.Impact{
			Entity:         "gpu/" + id,
			Reason:         xidError,
			Agent:          agent,
			Revision:       1,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
		})
	}

	return entry
}

// setEntries writes the entries of the Incident named name as the incident service does: a new generation.
func setEntries(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// recordDrain records Drained with reason, True for Succeeded, at the generation of the Incident, as the drainer does.
func recordDrain(ctx context.Context, name, reason string) {
	incident := getIncident(ctx, name)

	drainStatus := &incidentv1alpha1.IncidentStatus{
		Drain: &incidentv1alpha1.DrainStatus{
			Plan: &incidentv1alpha1.DrainPlan{},
		},
	}
	condition := incidentv1alpha1.StageCondition(
		incident,
		incidentv1alpha1.ConditionDrained,
		reason,
		"set by the spec",
	)

	_, err := stage.Record(ctx, env.Client, incident, sharedtypes.DrainerController, drainStatus, condition)
	Expect(err).NotTo(HaveOccurred())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// logCollectedOf returns the condition LogCollected of incident.
func logCollectedOf(incident *incidentv1alpha1.Incident) *metav1.Condition {
	return meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionLogCollected)
}

// beCondition matches a condition with status and reason, and a message that contains part.
func beCondition(status metav1.ConditionStatus, reason, part string) gomegatypes.GomegaMatcher {
	return And(
		Not(BeNil()),
		HaveField("Status", status),
		HaveField("Reason", reason),
		HaveField("Message", ContainSubstring(part)),
	)
}

// getPod reads the pod named name from the API server.
func getPod(ctx context.Context, name string) *corev1.Pod {
	pod := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)).To(Succeed())

	return pod
}

// podsOf returns the log collector pods of the node nodeName, from the API server.
func podsOf(ctx context.Context, nodeName string) []corev1.Pod {
	listed := &corev1.PodList{}
	Expect(env.Client.List(
		ctx,
		listed,
		client.InNamespace(namespace),
		client.MatchingLabels{incidentv1alpha1.LogCollectorLabel: incidentv1alpha1.LogCollectorLabelValue},
	)).To(Succeed())

	var pods []corev1.Pod

	for _, pod := range listed.Items {
		if pod.Spec.NodeName == nodeName {
			pods = append(pods, pod)
		}
	}

	return pods
}

// endPod sets the phase of the pod named name, as the kubelet does at the end of the pod.
func endPod(ctx context.Context, name string, phase corev1.PodPhase) {
	pod := getPod(ctx, name)
	pod.Status.Phase = phase
	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
}

// createUncachedPod creates the pod name of the Incident of the node with the DaemonSet label, which the cache leaves out.
func createUncachedPod(ctx context.Context, nodeName, name string) {
	GinkgoHelper()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{extensionsv1beta1.DaemonSetTemplateGenerationKey: "1"},
		},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "collector", Image: "busybox:1.36"}},
		},
	}
	Expect(controllerutil.SetControllerReference(getIncident(ctx, nodeName), pod, env.Scheme)).To(Succeed())
	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	DeferCleanup(deletePod, name)
}

// deletePod deletes the pod named name at once, as the kubelet does after the end of its grace period.
func deletePod(ctx context.Context, name string) {
	pods := env.Clientset.CoreV1().Pods(namespace)

	err := pods.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
	Expect(client.IgnoreNotFound(err)).To(Succeed())
}

// syncPod waits until the suite cache has the pod named name as the API server has it, or has no pod when it is gone.
func syncPod(ctx context.Context, name string) {
	GinkgoHelper()

	key := client.ObjectKey{Namespace: namespace, Name: name}

	Eventually(func(g Gomega) {
		live, cached := &corev1.Pod{}, &corev1.Pod{}
		liveErr, cachedErr := env.Client.Get(ctx, key, live), suiteCache.Get(ctx, key, cached)

		if liveErr != nil {
			g.Expect(apierrors.IsNotFound(liveErr)).To(BeTrue(), "%v", liveErr)
			g.Expect(cachedErr).To(HaveOccurred(), "the cache still has the pod %s", name)
			g.Expect(apierrors.IsNotFound(cachedErr)).To(BeTrue(), "%v", cachedErr)

			return
		}

		g.Expect(cachedErr).NotTo(HaveOccurred())
		g.Expect(cached.ResourceVersion).To(Equal(live.ResourceVersion))
	}).Should(Succeed())
}

// reconcileOnce runs reconciler once for the Incident named name, after the cache has the Incident of the API server.
func reconcileOnce(ctx context.Context, reconciler *Reconciler, name string) (reconcile.Result, error) {
	live := getIncident(ctx, name)

	Eventually(func(g Gomega) {
		cached := &incidentv1alpha1.Incident{}
		g.Expect(suiteCache.Get(ctx, client.ObjectKey{Name: name}, cached)).To(Succeed())
		g.Expect(cached.ResourceVersion).To(Equal(live.ResourceVersion))
	}).Should(Succeed())

	return reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// mustReconcile runs one reconcile that must not fail, and returns its result.
func mustReconcile(ctx context.Context, reconciler *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	result, err := reconcileOnce(ctx, reconciler, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}
