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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// The actions of the recovery ladders of the specs.
const (
	reboot = "REBOOT"
	reset  = "COMPONENT_RESET"
)

// The ValidationTests that the quarantines of the specs keep.
const (
	dcgmDiag = "dcgm-diag-test"
	ncclTest = "nccl-test"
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

// remediateRule is a rule that remediates the failures that match matches.
func remediateRule(name string, match v1alpha1.Match) v1alpha1.RemediationRule {
	return v1alpha1.RemediationRule{Name: name, Match: match}
}

// stopRule is a rule that stops the remediation of the failures that match matches.
func stopRule(name string, match v1alpha1.Match) v1alpha1.RemediationRule {
	return v1alpha1.RemediationRule{Name: name, Match: match, Remediate: ptr.To(false)}
}

// withPriority returns rule with the priority priority.
func withPriority(rule v1alpha1.RemediationRule, priority int32) v1alpha1.RemediationRule {
	rule.Priority = priority

	return rule
}

// loadPolicies creates a RemediationPolicy with rules, reads the policies as the controller does when it starts, and
// deletes the policy again: the controller reads the policies only once, and the next spec reads its own. It returns
// the policies and the name of the policy.
func loadPolicies(ctx context.Context, rules ...v1alpha1.RemediationRule) (*evaluator.Policies, string) {
	name := uniqueName("policy")

	return loadPoliciesNamed(ctx, name, rules...), name
}

// loadPoliciesNamed reads a RemediationPolicy named name with rules, as loadPolicies does: a restart of the controller
// after a change of the policy.
func loadPoliciesNamed(ctx context.Context, name string, rules ...v1alpha1.RemediationRule) *evaluator.Policies {
	policy := &v1alpha1.RemediationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.RemediationPolicySpec{Rules: rules},
	}

	if len(rules) > 0 {
		Expect(env.Client.Create(ctx, policy)).To(Succeed())
	}

	policies, err := evaluator.LoadPolicies(ctx, env.Client)

	if len(rules) > 0 {
		Expect(env.Client.Delete(ctx, policy)).To(Succeed())
	}

	Expect(err).NotTo(HaveOccurred())

	return policies
}

// newReconciler returns the reconciler of the remediation stage with policies, wired as the remediation controller
// wires it: it reads the Incidents and the requests from the cache, and the Nodes from the API server.
func newReconciler(policies *evaluator.Policies) *Reconciler {
	return NewReconciler(datastore.NewKubernetesStore(informers, cached), policies,
		requests.NewClient(cached, env.Client, env.Scheme), revalidation.NewClient(cached, env.Client, env.Scheme),
		env.Client)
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
	blind, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme, ByObject: map[client.Object]cache.ByObject{
		&v1alpha1.RemediationRequest{}: {Label: labels.SelectorFromSet(labels.Set{"example.com/never": "set"})},
	}})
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

// startManager runs the remediation controller with policies in a manager, as the remediation binary does, and stops
// it after the spec.
func startManager(policies *evaluator.Policies) {
	mgr, err := ctrl.NewManager(env.Config, env.ManagerOptions())
	Expect(err).NotTo(HaveOccurred())

	r := NewReconciler(datastore.NewKubernetesStore(mgr.GetCache(), mgr.GetClient()), policies,
		requests.NewClient(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetScheme()),
		revalidation.NewClient(mgr.GetClient(), mgr.GetAPIReader(), mgr.GetScheme()), mgr.GetAPIReader())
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

// createIncident creates the Incident of the node named name with the failures entries, as the router does, and
// deletes it and its requests after the spec: envtest runs no garbage collector.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, obj := range []client.Object{
			&v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: requests.Name(name)}},
			&v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: revalidation.Name(name)}},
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

// setEntries writes the failures of the Incident named name, as the router does: the Incident gets a new
// generation.
func setEntries(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every failure of the Incident named name, as the router does when the failures recover.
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

// cachedIncident reads the Incident named name from the cache, once the cache has the live Incident: the Incident
// that a pass reads.
func cachedIncident(ctx context.Context, name string) *v1alpha1.Incident {
	synced(ctx, name)

	incident := &v1alpha1.Incident{}
	Expect(informers.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// recordQuarantine records the quarantine of the Incident named name, as the quarantine stage does: the condition
// Quarantined with status and reason, and the quarantine section with the tests that the quarantine kept. The section
// names the Node of the quarantine, as the quarantine stage records it.
func recordQuarantine(ctx context.Context, name string, quarantine *v1alpha1.QuarantineStatus,
	status metav1.ConditionStatus, reason string) {
	quarantine.NodeUID = types.UID("uid-of-" + name)
	incident := getIncident(ctx, name)
	Expect(stages.RecordQuarantine(ctx, incident, quarantine, v1alpha1.StageCondition(incident,
		v1alpha1.ConditionQuarantined, status, reason, "set by the spec"))).To(Succeed())
}

// quarantine records a quarantine that cordons the node, with the tests that it kept.
func quarantine(ctx context.Context, name string, tests ...string) {
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true, Tests: tests}, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
}

// endQuarantine records the end of the quarantine with reason: Unquarantined, Cancelled or NodeDeleted. The section
// keeps the tests.
func endQuarantine(ctx context.Context, name, reason string, tests ...string) {
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Tests: tests}, metav1.ConditionFalse, reason)
}

// recordDrain records the drain of the Incident named name, as the drain stage does: the condition Drained with
// status and reason, and the drain section that started at start, with the devices of a partial drain.
func recordDrain(ctx context.Context, name string, start time.Time, status metav1.ConditionStatus, reason string,
	devices ...v1alpha1.EntitySelector) {
	incident := getIncident(ctx, name)
	Expect(stages.RecordDrain(ctx, incident, &v1alpha1.DrainStatus{
		RuleSet:   "gpu-nodes/default",
		StartTime: ptr.To(metav1.NewTime(start)),
		Devices:   devices,
	}, v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, "set by the spec"))).To(Succeed())
}

// drain records a drain that succeeded: of the whole node with no devices, else of the devices.
func drain(ctx context.Context, name string, devices ...v1alpha1.EntitySelector) {
	recordDrain(ctx, name, time.Now(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded, devices...)
}

// synced waits until the cache has the live Incident named name, and the live state of its requests, as the cache
// has them before the pass that their change queues.
func synced(ctx context.Context, name string) {
	waitCached(ctx, &v1alpha1.Incident{}, name)
	waitCached(ctx, &v1alpha1.RemediationRequest{}, requests.Name(name))
	waitCached(ctx, &v1alpha1.ValidationRequest{}, revalidation.Name(name))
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

// revalidatedOf returns the condition Revalidated of the Incident named name.
func revalidatedOf(ctx context.Context, name string) *metav1.Condition {
	return conditionOf(getIncident(ctx, name), v1alpha1.ConditionRevalidated)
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

// validationRequest reads the ValidationRequest named name from the API server, or returns nil when there is none.
func validationRequest(ctx context.Context, name string) *v1alpha1.ValidationRequest {
	request := &v1alpha1.ValidationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		return nil
	}

	Expect(err).NotTo(HaveOccurred())

	return request
}

// validationRequestsOf returns the ValidationRequests that target the node named name.
func validationRequestsOf(ctx context.Context, name string) []v1alpha1.ValidationRequest {
	list := &v1alpha1.ValidationRequestList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var targeting []v1alpha1.ValidationRequest

	for _, request := range list.Items {
		for _, target := range request.TargetNodeNames() {
			if target == name {
				targeting = append(targeting, request)
			}
		}
	}

	return targeting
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

// createRemediationRequest creates the RemediationRequest named name of the action on target, controlled by owner
// when it is not nil, such as the request of an earlier decision or of another Incident, and deletes it after the
// spec.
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

// drainedNode creates a Node, and its Incident with entries, quarantined with tests and drained as the whole node: the
// Incident that the remediation stage acts on.
func drainedNode(ctx context.Context, entries func(node string) []v1alpha1.IncidentEntry, tests ...string) string {
	name := uniqueName("node")
	createNode(ctx, name, nil)
	createIncident(ctx, name, entries(name)...)
	quarantine(ctx, name, tests...)
	drain(ctx, name)

	return name
}

// rebootFailure is the failure of a node whose recovery ladder starts with a reboot of the node.
func rebootFailure(node string) []v1alpha1.IncidentEntry {
	return []v1alpha1.IncidentEntry{nodeFailure(node, reboot)}
}

// decideOnce runs the pass that decides the remediation of the drained Incident named name: Pending.
func decideOnce(ctx context.Context, r *Reconciler, name string) {
	pass(ctx, r, name)
	Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonPending))
}

// startedRemediation runs the two passes that start the remediation of the drained Incident named name: the decision,
// and the create of its RemediationRequest. It returns the request.
func startedRemediation(ctx context.Context, r *Reconciler, name string) *v1alpha1.RemediationRequest {
	decideOnce(ctx, r, name)

	pass(ctx, r, name)
	Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

	request := remediationRequest(ctx, requests.Name(name))
	Expect(request).NotTo(BeNil())

	return request
}

// waitRequeueResult matches the result of a pass that waits: a requeue after 30 seconds, behind the decisions.
func waitRequeueResult() gomegatypes.GomegaMatcher {
	return And(HaveField("RequeueAfter", 30*time.Second), HaveField("Priority", Not(BeNil())))
}

// clientOver returns a client that reads reader, a cache, and writes to the API server, as the client of a manager
// does.
func clientOver(reader client.Reader) (client.Client, error) {
	return client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: reader}})
}
