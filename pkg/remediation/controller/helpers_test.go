package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The actions of the recovery ladders of the specs.
const (
	reboot = "REBOOT"
	reset  = "COMPONENT_RESET"
)

// The field managers of the other stages, as their controllers name them. The specs record the sections of these
// stages as they do.
const (
	quarantineStage = "quarantine"
	drainStage      = "drainer"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// matchAll matches every failure.
func matchAll() v1alpha1.Match {
	return v1alpha1.Match{Any: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: "true"}}}
}

// incidentMatch matches the failures for which expression is true.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}

// nodeMatch matches the failures of the Nodes for which expression is true.
func nodeMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// remediationOff matches the Nodes with the label example.com/remediation=off.
func remediationOff() v1alpha1.Match {
	return nodeMatch("'example.com/remediation' in node.metadata.labels && " +
		"node.metadata.labels['example.com/remediation'] == 'off'")
}

// remediateRule is a rule whose remediation section remediates the failures that match matches.
func remediateRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Remediation: &v1alpha1.RemediationSection{Enabled: true}}
}

// stopRule is a rule whose remediation section turns off the remediation of the failures that match matches.
func stopRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Remediation: &v1alpha1.RemediationSection{Enabled: false}}
}

// withPriority returns rule with the priority priority.
func withPriority(rule v1alpha1.PipelineRule, priority int32) v1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// withParameters returns rule with the parameters of its remediation section.
func withParameters(rule v1alpha1.PipelineRule, parameters map[string]string) v1alpha1.PipelineRule {
	rule.Remediation.Parameters = parameters

	return rule
}

// loadPolicies creates a PipelinePolicy with rules, and reads the policies as the controller does when it starts. It
// then deletes the policy, so the next spec reads its own. It returns the policies and the name of the policy.
func loadPolicies(ctx context.Context, rules ...v1alpha1.PipelineRule) (*pipelinepolicy.Policies, string) {
	name := uniqueName("policy")

	return loadPoliciesNamed(ctx, name, rules...), name
}

// loadPoliciesNamed reads a PipelinePolicy named name with rules, as loadPolicies does: a restart of the controller
// after a change of the policy.
func loadPoliciesNamed(ctx context.Context, name string, rules ...v1alpha1.PipelineRule) *pipelinepolicy.Policies {
	policy := &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}

	if len(rules) > 0 {
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
	}

	policies, err := pipelinepolicy.Load(ctx, env.Client)

	if len(rules) > 0 {
		Expect(env.Client.Delete(ctx, policy)).To(Succeed())
	}

	Expect(err).NotTo(HaveOccurred())

	return policies
}

// newReconciler returns the reconciler of the remediation stage with policies, wired as the remediation controller
// wires it: it reads the Incidents and the requests from the cache, and the Nodes from the API server.
func newReconciler(policies *pipelinepolicy.Policies) *Reconciler {
	return NewReconciler(cached, policies, requests.NewClient(cached, env.Client, env.Scheme), env.Client)
}

// remediating returns a reconciler whose one rule remediates every failure, and the name of its rule set.
func remediating(ctx context.Context) (*Reconciler, string) {
	policies, policy := loadPolicies(ctx, remediateRule("all", matchAll()))

	return newReconciler(policies), v1alpha1.RuleSetName(policy, "all")
}

// noPermissions returns the configuration of a client of a user with no permission: the API server refuses each of
// its requests with Forbidden. The user of envtest can impersonate it.
func noPermissions() *rest.Config {
	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "no-permissions"}

	return cfg
}

// refusedClient returns a client whose every request the API server refuses.
func refusedClient() client.Client {
	c, err := client.New(noPermissions(), client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// refusedWritesClient returns a client that reads the cache of the suite, and whose writes the API server refuses.
func refusedWritesClient() client.Client {
	c, err := client.New(noPermissions(), client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: informers}})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// blindToRequests returns a started cache that never has a RemediationRequest, as a cache that lags each of them, and
// stops it after the spec.
func blindToRequests() cache.Cache {
	options := CacheOptions()
	options.Scheme = env.Scheme

	for obj, byObject := range options.ByObject {
		if _, ok := obj.(*v1alpha1.RemediationRequest); ok {
			byObject.Label = labels.SelectorFromSet(labels.Set{"example.com/never": "set"})
			options.ByObject[obj] = byObject
		}
	}

	blind, err := cache.New(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(blind.Start(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})

	Expect(blind.WaitForCacheSync(ctx)).To(BeTrue())

	return blind
}

// startManager runs the remediation controller with policies in a manager, as the controller-manager does, and stops
// it after the spec.
func startManager(policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = CacheOptions()

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	r := NewReconciler(mgr.GetClient(), policies,
		requests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetScheme()), mgr.GetAPIReader())
	Expect(r.SetupWithManager(mgr)).To(Succeed())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(mgr.Start(ctx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})
}

// createNode creates the Node named name with labels, and deletes it after the spec.
func createNode(ctx context.Context, name string, nodeLabels map[string]string) *corev1.Node {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: nodeLabels}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
			To(Succeed())
	})

	return node
}

// createIncident creates the Incident of the node named name with entries, as the incident service does. It deletes
// the Incident and its request after the spec, because envtest runs no garbage collector.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, obj := range []client.Object{
			&v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: stage.RequestName(name)}},
			incident,
		} {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		}
	})

	return incident
}

// nodeSelector selects the node named node.
func nodeSelector(node string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
}

// gpu selects the GPU id.
func gpu(id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "GPU", Match: id}
}

// nodeFailure is an open failure of the node named node whose recovery ladder starts with action on the node.
func nodeFailure(node, action string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{
		Type:    v1alpha1.IncidentTypeNodeFailed,
		Status:  metav1.ConditionTrue,
		Message: "node failure",
		Impact: []v1alpha1.Impact{{
			Selector:       nodeSelector(node),
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: action}},
			Reasons:        []string{"DeviceFellOffBus"},
		}},
	}
}

// degradedNode is an open failure that degrades the node named node, whose recovery ladder starts with action on the
// node.
func degradedNode(node, action string) v1alpha1.IncidentEntry {
	entry := nodeFailure(node, action)
	entry.Type = v1alpha1.IncidentTypeNodeDegraded
	entry.Message = "node degraded"

	return entry
}

// gpuFailure is an open failure of the GPU id whose recovery ladder starts with action at the scope scope.
func gpuFailure(id string, scope v1alpha1.ScopeType, action string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{
		Type:    v1alpha1.IncidentTypeDeviceFailed,
		Status:  metav1.ConditionTrue,
		Message: "GPU failure of " + id,
		Impact: []v1alpha1.Impact{{
			Selector:       gpu(id),
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: scope, Action: action}},
			Reasons:        []string{"GpuDoubleBitEccError"},
		}},
	}
}

// resolved returns entry with the status False: the failure is resolved.
func resolved(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Status = metav1.ConditionFalse

	return entry
}

// setEntries writes the failures of the Incident named name, as the incident service does: the Incident gets a new
// generation.
func setEntries(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every failure of the Incident named name, as the incident service does when the failures recover.
func resolveAll(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	for i := range incident.Spec.Incidents {
		incident.Spec.Incidents[i].Status = metav1.ConditionFalse
	}

	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// readCachedIncident reads the Incident named name from the cache, once the cache has the live Incident: the Incident
// that a pass reads.
func readCachedIncident(ctx context.Context, name string) *v1alpha1.Incident {
	synced(ctx, name)

	incident := &v1alpha1.Incident{}
	Expect(informers.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// recordQuarantine records the quarantine of the Incident named name, as the quarantine stage does: the condition
// Quarantined with status and reason, and the quarantine section.
func recordQuarantine(ctx context.Context, name string, quarantine *v1alpha1.QuarantineStatus,
	status metav1.ConditionStatus, reason string) {
	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{Quarantine: quarantine},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// quarantine records a quarantine that cordons the node.
func quarantine(ctx context.Context, name string) {
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
}

// endQuarantine records the end of the quarantine with reason, and no quarantine section. The quarantine stage ends a
// quarantine only at its release, with Unquarantined, and the release removes the section.
func endQuarantine(ctx context.Context, name, reason string) {
	recordQuarantine(ctx, name, nil, metav1.ConditionFalse, reason)
}

// uncordon uncordons the Node named name, as an operator does after the quarantine stage cordoned it. The specs record
// the quarantine with no Node update, so it cordons the Node first. The quarantine stage cordons the node again and
// records nothing: the condition Quarantined stays as it is.
func uncordon(ctx context.Context, name string) {
	for _, cordoned := range []bool{true, false} {
		node := &corev1.Node{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
		node.Spec.Unschedulable = cordoned
		Expect(env.Client.Update(ctx, node)).To(Succeed())
	}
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

// recordDrain records the drain of the Incident named name, as the drain stage does: the condition Drained with
// status and reason, and the drain section that started at start, with the devices of a partial drain.
func recordDrain(ctx context.Context, name string, start time.Time, status metav1.ConditionStatus, reason string,
	devices ...v1alpha1.EntitySelector) {
	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, drainStage, &v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{
		RuleSet:   "gpu-nodes/default",
		StartTime: ptr.To(metav1.NewTime(start)),
		Devices:   devices,
	}}, v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// drain records a drain that succeeded: of the whole node with no devices, else of the devices.
func drain(ctx context.Context, name string, devices ...v1alpha1.EntitySelector) {
	recordDrain(ctx, name, time.Now(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded, devices...)
}

// catchUp records the condition Drained again with the generation of the Incident named name. The drain stage does so
// after a change of the spec that the drain covers.
func catchUp(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	_, err := stage.Record(ctx, env.Client, incident, drainStage,
		&v1alpha1.IncidentStatus{Drain: incident.Status.Drain},
		stage.CurrentCondition(incident, v1alpha1.ConditionDrained))
	Expect(err).NotTo(HaveOccurred())
}

// synced waits until the cache has the live Incident named name and its live request, as before the pass that a
// change queues.
func synced(ctx context.Context, name string) {
	waitCached(ctx, &v1alpha1.Incident{}, name)
	waitCached(ctx, &v1alpha1.RemediationRequest{}, stage.RequestName(name))
}

// waitCached waits until the cache has the live object named name of the type of like: the same resourceVersion, or
// no object.
func waitCached(ctx context.Context, like client.Object, name string) {
	key := client.ObjectKey{Name: name}

	Eventually(ctx, func(g Gomega) {
		live, ok := like.DeepCopyObject().(client.Object)
		g.Expect(ok).To(BeTrue())

		inCache, ok := like.DeepCopyObject().(client.Object)
		g.Expect(ok).To(BeTrue())

		liveErr := env.Client.Get(ctx, key, live)
		cacheErr := informers.Get(ctx, key, inCache)

		if apierrors.IsNotFound(liveErr) {
			g.Expect(apierrors.IsNotFound(cacheErr)).To(BeTrue(), "the cache still has %s", name)

			return
		}

		g.Expect(liveErr).NotTo(HaveOccurred())
		g.Expect(cacheErr).NotTo(HaveOccurred())
		g.Expect(inCache.GetResourceVersion()).To(Equal(live.GetResourceVersion()))
	}).Should(Succeed())
}

// reconcileOnce runs one pass of the stage for the Incident named name, once the cache has the live objects.
func reconcileOnce(ctx context.Context, r *Reconciler, name string) (reconcile.Result, error) {
	synced(ctx, name)

	return r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
}

// runPass runs the steps of one pass of the stage on incident, which can be older than the Incident of the cache. It is
// the block of Reconcile after the read of the Incident. The steps get the part of incident that the cache keeps.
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

// pass runs one pass of the stage for the Incident named name, which must succeed.
func pass(ctx context.Context, r *Reconciler, name string) reconcile.Result {
	result, err := reconcileOnce(ctx, r, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}

// conditionOf returns the condition of type conditionType of incident, or nil.
func conditionOf(incident *v1alpha1.Incident, conditionType string) *metav1.Condition {
	return meta.FindStatusCondition(incident.Status.Conditions, conditionType)
}

// remediatedOf returns the condition Remediated of the Incident named name.
func remediatedOf(ctx context.Context, name string) *metav1.Condition {
	return conditionOf(getIncident(ctx, name), v1alpha1.ConditionRemediated)
}

// beCondition matches a condition with status and reason, and a message that contains each of parts.
func beCondition(status metav1.ConditionStatus, reason string, parts ...string) gomegatypes.GomegaMatcher {
	matchers := []gomegatypes.GomegaMatcher{
		Not(BeNil()),
		HaveField("Status", status),
		HaveField("Reason", reason),
	}

	for _, part := range parts {
		matchers = append(matchers, HaveField("Message", ContainSubstring(part)))
	}

	return And(matchers...)
}

// remediationRequest reads the RemediationRequest named name from the API server, or returns nil when there is none.
func remediationRequest(ctx context.Context, name string) *v1alpha1.RemediationRequest {
	request := &v1alpha1.RemediationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		return nil
	}

	Expect(err).NotTo(HaveOccurred())

	return request
}

// requestsOf returns the RemediationRequests that the Incident named name controls.
func requestsOf(ctx context.Context, name string) []v1alpha1.RemediationRequest {
	incident := getIncident(ctx, name)

	list := &v1alpha1.RemediationRequestList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var controlled []v1alpha1.RemediationRequest

	for _, request := range list.Items {
		if metav1.IsControlledBy(&request, incident) {
			controlled = append(controlled, request)
		}
	}

	return controlled
}

// requestCondition is a condition of a RemediationRequest, as a remediation plugin sets it.
func requestCondition(conditionType string, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.Now(),
	}
}

// reportRemediation sets the conditions of the RemediationRequest named name, as its remediation plugin does.
func reportRemediation(ctx context.Context, name string, conditions ...metav1.Condition) {
	request := remediationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	request.Status.Conditions = conditions
	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}

// remediationSucceeded plays the remediation plugin that accepted the request and reports the end of its action.
func remediationSucceeded(ctx context.Context, name string) {
	reportRemediation(ctx, name,
		requestCondition(v1alpha1.ConditionAccepted, metav1.ConditionTrue, "Accepted", "Rebooting the node"),
		requestCondition(v1alpha1.ConditionSucceeded, metav1.ConditionTrue, "Rebooted", "The node rebooted"))
}

// createRemediationRequest creates the RemediationRequest named name of action on target, and deletes it after the
// spec. owner, when it is not nil, controls the request.
func createRemediationRequest(ctx context.Context, name string, target v1alpha1.EntitySelector, action string,
	owner *v1alpha1.Incident) *v1alpha1.RemediationRequest {
	request := &v1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RemediationRequestSpec{ImpactSelector: target, RecoveryAction: action},
	}

	if owner != nil {
		request.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(owner,
			v1alpha1.GroupVersion.WithKind("Incident"))}
	}

	Expect(env.Client.Create(ctx, request)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, request))).To(Succeed())
	})

	return request
}

// drainedNode creates a Node, and its Incident with entries, quarantined and drained as the whole node: the Incident
// that the remediation stage acts on.
func drainedNode(ctx context.Context, entries func(node string) []v1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name, nil)
	createIncident(ctx, name, entries(name)...)
	quarantine(ctx, name)
	drain(ctx, name)

	return name
}

// resolvedNode creates a Node, and its Incident with a failure that was resolved before the remediation started. The
// failure keeps its impact, as the incident service keeps it. The quarantine stage pauses the quarantine.
func resolvedNode(ctx context.Context) string {
	name := uniqueName("node")
	createNode(ctx, name, nil)
	createIncident(ctx, name, resolved(nodeFailure(name, reboot)))
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionFalse,
		v1alpha1.ReasonPaused)

	return name
}

// rebootFailure is the failure of a node whose recovery ladder starts with a reboot of the node.
func rebootFailure(node string) []v1alpha1.IncidentEntry {
	return []v1alpha1.IncidentEntry{nodeFailure(node, reboot)}
}

// decideOnce runs the pass that decides the remediation of the drained Incident named name. The pass records the
// remediation section with the name of its request and the generation of the Incident. It records the condition
// Remediated InProgress in the same write. The next pass creates the request. The titles of the specs call such a
// remediation Pending, as fault-remediation does.
func decideOnce(ctx context.Context, r *Reconciler, name string) {
	pass(ctx, r, name)

	incident := getIncident(ctx, name)
	Expect(incident.Status.Remediation).To(And(HaveField("Request", stage.RequestName(name)),
		HaveField("ObservedGeneration", incident.Generation)))
	Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(
		beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress, "Waiting for the RemediationRequest"),
		HaveField("ObservedGeneration", incident.Generation)), "the decision records InProgress")
	Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil(), "the decision creates no request")
}

// startedRemediation runs the two passes that start the remediation of the drained Incident named name: the decision
// with InProgress, and the create of its RemediationRequest. It returns the request.
func startedRemediation(ctx context.Context, r *Reconciler, name string) *v1alpha1.RemediationRequest {
	decideOnce(ctx, r, name)

	pass(ctx, r, name)
	Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

	request := remediationRequest(ctx, stage.RequestName(name))
	Expect(request).NotTo(BeNil())

	return request
}

// expectNoWrite runs one pass for the Incident named name. It checks that the pass writes nothing and creates no
// request, as for a policy that stops the remediation.
func expectNoWrite(ctx context.Context, r *Reconciler, name string) {
	before := getIncident(ctx, name)

	pass(ctx, r, name)

	Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
	Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
}

// waitRequeueResult matches the result of a pass that waits: a requeue after 30 seconds, behind the decisions.
func waitRequeueResult() gomegatypes.GomegaMatcher {
	return And(HaveField("RequeueAfter", 30*time.Second), HaveField("Priority", Not(BeNil())))
}

// expectCollision runs one pass for the Incident named name, which fails because another object holds the name of its
// request. The rate limiter of the controller then runs the pass again.
func expectCollision(ctx context.Context, r *Reconciler, name string) {
	_, err := reconcileOnce(ctx, r, name)
	Expect(kubeclient.IsCollision(err)).To(BeTrue(), "error: %v", err)
}
