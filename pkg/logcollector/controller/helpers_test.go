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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// namespace is the namespace of the pods of the specs.
const namespace = metav1.NamespaceDefault

// drainStage is the field manager of the drain stage, with which the specs record Drained.
const drainStage = "drainer"

// agent is the reporter that owns the impacts of the specs: namespace/name of its service account.
const agent = "monitors/health-monitor"

// xidError is the reason of the faults of the specs.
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

// refusedPodFile is a pod file that decodes, and that the API server refuses: its container name is not valid.
const refusedPodFile = `apiVersion: v1
kind: Pod
spec:
  containers:
  - name: Collector
    image: busybox:1.36
`

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// collectRule is a rule for every failure whose log collection section is enabled or not.
func collectRule(enabled bool) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: "logs", Match: matchAll(),
		LogCollection: &v1alpha1.LogCollectionSection{Enabled: enabled}}
}

// matchAll matches every failure.
func matchAll() v1alpha1.Match {
	return v1alpha1.Match{Any: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: "true"}}}
}

// loadPolicies creates a PipelinePolicy with rules, loads the policies, and deletes the PipelinePolicy.
func loadPolicies(ctx context.Context, rules ...v1alpha1.PipelineRule) *pipelinepolicy.Policies {
	policy := &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(env.Client.Delete(ctx, policy)).To(Succeed())
	Expect(err).NotTo(HaveOccurred())

	return policies
}

// loadPodFile writes file to a file, and reads it as the controller-manager does at its start.
func loadPodFile(file string) *corev1.Pod {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "pod.yaml")
	Expect(os.WriteFile(path, []byte(file), 0o600)).To(Succeed())

	pod, err := LoadPod(path)
	Expect(err).NotTo(HaveOccurred())

	return pod
}

// newCollector returns a log collection stage with policies and file, which reads the suite cache, and its clock.
func newCollector(policies *pipelinepolicy.Policies,
	file string) (*Reconciler, *clocktesting.FakePassiveClock) {
	GinkgoHelper()

	c, err := client.New(env.Config, client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: suiteCache}})
	Expect(err).NotTo(HaveOccurred())

	clk := clocktesting.NewFakePassiveClock(time.Now())

	return NewReconciler(c, policies, loadPodFile(file), namespace, clk), clk
}

// startManager runs the logcollector controller with policies in a manager until the end of the spec.
func startManager(ctx context.Context, policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, nil, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	r := NewReconciler(mgr.GetClient(), policies, loadPodFile(podFile), namespace,
		clocktesting.NewFakePassiveClock(time.Now()))
	Expect(r.SetupWithManager(mgr)).To(Succeed())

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

// drainedNode creates a Node and its Incident with the entries of entries, drained at its generation.
func drainedNode(ctx context.Context, entries func(node string) []v1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name)
	createIncident(ctx, name, entries(name)...)
	recordDrain(ctx, name, v1alpha1.ReasonSucceeded)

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

// createIncident creates the Incident of the Node named name with entries, and deletes it and its pods at the end.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.IncidentSpec{Incidents: entries,
			NodeMeta: &v1alpha1.NodeMeta{Name: name, UID: node.UID}},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, pod := range podsOf(ctx, name) {
			deletePod(ctx, pod.Name)
		}

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})
}

// nodeFailure is an open failure of the node named node, whose recovery ladder reboots the node.
func nodeFailure(node string) []v1alpha1.IncidentEntry {
	return []v1alpha1.IncidentEntry{nodeEntry(node)}
}

// nodeEntry is the NodeFailed entry of the node named node, with one open fault whose ladder reboots the node.
func nodeEntry(node string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
		Impact: []v1alpha1.Impact{{Reason: xidError, Agent: agent,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}}}}
}

// gpuEntry is the DeviceFailed entry with one open fault for each GPU of ids, whose ladder resets the GPU.
func gpuEntry(ids ...string) v1alpha1.IncidentEntry {
	entry := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed}
	for _, id := range ids {
		entry.Impact = append(entry.Impact, v1alpha1.Impact{Entity: "gpu/" + id, Reason: xidError, Agent: agent,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}})
	}

	return entry
}

// setEntries writes the failures of the Incident named name as the incident service does: a new generation.
func setEntries(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// recordDrain records Drained with reason, True for Succeeded, at the generation of the Incident, as the drainer does.
func recordDrain(ctx context.Context, name, reason string) {
	incident := getIncident(ctx, name)

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	_, err := stage.Record(ctx, env.Client, incident, drainStage, &v1alpha1.IncidentStatus{
		Drain: &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{}, ObservedGeneration: incident.Generation}},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// logCollectedOf returns the condition LogCollected of incident.
func logCollectedOf(incident *v1alpha1.Incident) *metav1.Condition {
	return meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionLogCollected)
}

// beCondition matches a condition with status and reason, and a message that contains part.
func beCondition(status metav1.ConditionStatus, reason, part string) gomegatypes.GomegaMatcher {
	return And(Not(BeNil()), HaveField("Status", status), HaveField("Reason", reason),
		HaveField("Message", ContainSubstring(part)))
}

// getPod reads the pod named name from the API server.
func getPod(ctx context.Context, name string) *corev1.Pod {
	pod := &corev1.Pod{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, pod)).To(Succeed())

	return pod
}

// podsOf returns the log collector pods of the node named node, from the API server.
func podsOf(ctx context.Context, node string) []corev1.Pod {
	list := &corev1.PodList{}
	Expect(env.Client.List(ctx, list, client.InNamespace(namespace),
		client.MatchingLabels{v1alpha1.LogCollectorLabel: podLabelValue})).To(Succeed())

	var pods []corev1.Pod

	for _, pod := range list.Items {
		if pod.Spec.NodeName == node {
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

// deletePod deletes the pod named name at once, as the kubelet does after the end of its grace period.
func deletePod(ctx context.Context, name string) {
	err := env.Clientset.CoreV1().Pods(namespace).Delete(ctx, name,
		metav1.DeleteOptions{GracePeriodSeconds: new(int64(0))})
	Expect(client.IgnoreNotFound(err)).To(Succeed())
}

// syncPod waits until the suite cache has the pod named name as the API server has it, or has no pod when it is gone.
func syncPod(ctx context.Context, name string) {
	GinkgoHelper()

	key := client.ObjectKey{Namespace: namespace, Name: name}

	Eventually(func(g Gomega) {
		live, cached := &corev1.Pod{}, &corev1.Pod{}
		liveErr, cachedErr := env.Client.Get(ctx, key, live), suiteCache.Get(ctx, key, cached)

		if apierrors.IsNotFound(liveErr) {
			g.Expect(apierrors.IsNotFound(cachedErr)).To(BeTrue(), "the cache still has the pod %s", name)

			return
		}

		g.Expect(liveErr).NotTo(HaveOccurred())
		g.Expect(cachedErr).NotTo(HaveOccurred())
		g.Expect(cached.ResourceVersion).To(Equal(live.ResourceVersion))
	}).Should(Succeed())
}

// pass runs one pass of r for the Incident named name, after the cache has the Incident of the API server.
func pass(ctx context.Context, r *Reconciler, name string) (reconcile.Result, error) {
	live := getIncident(ctx, name)

	Eventually(func(g Gomega) {
		cached := &v1alpha1.Incident{}
		g.Expect(suiteCache.Get(ctx, client.ObjectKey{Name: name}, cached)).To(Succeed())
		g.Expect(cached.ResourceVersion).To(Equal(live.ResourceVersion))
	}).Should(Succeed())

	return r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// mustPass runs one pass that must not fail, and returns its result.
func mustPass(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	result, err := pass(ctx, r, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}
