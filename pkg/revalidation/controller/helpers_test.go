package controller

import (
	"context"
	"fmt"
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
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The actions of the recovery ladders of the specs.
const (
	// reboot is the action that reboots the node.
	reboot = "REBOOT"
	// reset is the action that resets a device.
	reset = "COMPONENT_RESET"
)

// The ValidationTests of the specs.
const (
	// dcgmDiag is the name of the DCGM diagnostic test of the specs.
	dcgmDiag = "dcgm-diag-test"
	// ncclTest is the name of the NCCL test of the specs.
	ncclTest = "nccl-test"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// incidentMatch matches the failures for which every expression is true.
func incidentMatch(expressions ...string) v1alpha1.Match {
	rules := make([]v1alpha1.Rule, 0, len(expressions))
	for _, expression := range expressions {
		rules = append(rules, v1alpha1.Rule{Kind: v1alpha1.RuleKindIncident, Expression: expression})
	}

	return v1alpha1.Match{All: rules}
}

// checkMatch matches the failures with the reason check, the check of a health monitor.
func checkMatch(check string) v1alpha1.Match {
	return incidentMatch(fmt.Sprintf(
		"has(incident.impact) && incident.impact.exists(i, has(i.reasons) && '%s' in i.reasons)", check))
}

// testsRule is a rule whose revalidation section names tests for the failures that match.
func testsRule(name string, match v1alpha1.Match, tests ...string) v1alpha1.PipelineRule {
	section := &v1alpha1.RevalidationSection{Enabled: true}
	for _, test := range tests {
		section.Tests = append(section.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return v1alpha1.PipelineRule{Name: name, Match: match, Revalidation: section}
}

// offRule is a rule whose revalidation section turns off the validation of the failures that match.
func offRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Revalidation: &v1alpha1.RevalidationSection{Enabled: false}}
}

// withPriority returns rule with the priority priority.
func withPriority(rule v1alpha1.PipelineRule, priority int32) v1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// loadPolicies creates a PipelinePolicy named name with rules, loads the policies, and deletes the PipelinePolicy.
func loadPolicies(ctx context.Context, name string, rules ...v1alpha1.PipelineRule) *pipelinepolicy.Policies {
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

// loadTests reads a PipelinePolicy with rules, as loadPolicies does, with a name of its own.
func loadTests(ctx context.Context, rules ...v1alpha1.PipelineRule) *pipelinepolicy.Policies {
	return loadPolicies(ctx, uniqueName("policy"), rules...)
}

// newReconciler returns a reconciler with policies: it reads the cache, and the Nodes from the API server.
func newReconciler(policies *pipelinepolicy.Policies) *Reconciler {
	return NewReconciler(cached, policies, requests.NewClient(cached, env.Client, env.Scheme), env.Client)
}

// revalidating returns a reconciler whose one rule turns the revalidation on for every failure, with tests.
func revalidating(ctx context.Context, tests ...string) *Reconciler {
	return newReconciler(loadTests(ctx, testsRule("default", incidentMatch("true"), tests...)))
}

// refusedWritesClient returns a client that reads the cache of the suite, and whose writes the API server refuses.
func refusedWritesClient() client.Client {
	cfg := rest.CopyConfig(env.Config)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: "no-permissions"}

	c, err := client.New(cfg, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: informers}})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// startManager runs the revalidation controller with policies in a manager until the end of the spec.
func startManager(policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.RevalidationView()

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

// createIncident creates the Incident named name with entries, and deletes it and its request after the spec.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, obj := range []client.Object{
			&v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: stage.RequestName(name)}},
			incident,
		} {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, obj))).To(Succeed())
		}
	})

	return incident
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
			Selector:       v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: action}},
			Reasons:        []string{"DeviceFellOffBus"},
		}},
	}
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

// checkFailure is an open failure of the GPU id, which the check reported.
func checkFailure(check, id string) v1alpha1.IncidentEntry {
	entry := gpuFailure(id, v1alpha1.ScopeDevice, reset)
	entry.Message = check + " on " + id
	entry.Impact[0].Reasons = []string{check}

	return entry
}

// resolved returns entry with the status False: the failure is resolved.
func resolved(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Status = metav1.ConditionFalse

	return entry
}

// setEntries writes the failures of the Incident named name as the incident service does: a new generation.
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

// The field managers of the other stages, with which the specs record the sections of these stages.
const (
	// quarantineStage is the field manager of the quarantine stage.
	quarantineStage = "quarantine"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
	// remediationStage is the field manager of the remediation stage.
	remediationStage = "remediation"
)

// record records section, the section of the stage of fieldOwner, and the condition of the stage, as that stage does.
func record(ctx context.Context, incident *v1alpha1.Incident, fieldOwner string, section *v1alpha1.IncidentStatus,
	condition metav1.Condition) error {
	_, err := stage.Record(ctx, env.Client, incident, fieldOwner, section, condition)

	return err
}

// recordQuarantine records the quarantine section and the condition Quarantined of the Incident named name.
func recordQuarantine(ctx context.Context, name string, quarantine *v1alpha1.QuarantineStatus,
	status metav1.ConditionStatus, reason string) {
	incident := getIncident(ctx, name)
	Expect(record(ctx, incident, quarantineStage, &v1alpha1.IncidentStatus{Quarantine: quarantine},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, "set by the spec"))).
		To(Succeed())
}

// quarantine records a quarantine that cordons the node.
func quarantine(ctx context.Context, name string) {
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
}

// pauseQuarantine records the quarantine of a resolved Incident whose release waits for the validation: Paused.
func pauseQuarantine(ctx context.Context, name string) {
	recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionFalse,
		v1alpha1.ReasonPaused)
}

// endQuarantine records the end of the quarantine with reason and no section, as the release of the quarantine stage.
func endQuarantine(ctx context.Context, name, reason string) {
	recordQuarantine(ctx, name, nil, metav1.ConditionFalse, reason)
}

// uncordon cordons and then uncordons the Node named name, as an operator does after a quarantine.
func uncordon(ctx context.Context, name string) {
	for _, cordoned := range []bool{true, false} {
		node := &corev1.Node{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
		node.Spec.Unschedulable = cordoned
		Expect(env.Client.Update(ctx, node)).To(Succeed())
	}
}

// markDeleted deletes the Incident named name while a finalizer of the quarantine stage keeps it until the spec ends.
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

// recordDrain records the drain section and the condition Drained of the Incident named name.
func recordDrain(ctx context.Context, name string, _ time.Time, status metav1.ConditionStatus, reason string,
	devices ...v1alpha1.EntitySelector) {
	incident := getIncident(ctx, name)
	Expect(record(ctx, incident, drainStage, &v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{
		Plan:               &v1alpha1.DrainPlan{Devices: devices},
		ObservedGeneration: incident.Generation,
	}}, v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, status, reason, "set by the spec"))).To(Succeed())
}

// drain records a drain that succeeded: of the whole node with no devices, else of the devices.
func drain(ctx context.Context, name string, devices ...v1alpha1.EntitySelector) {
	recordDrain(ctx, name, time.Now(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded, devices...)
}

// recordRemediation records a remediation section of the Incident named name, and Remediated with a non-empty reason.
func recordRemediation(ctx context.Context, name, reason string) {
	incident := getIncident(ctx, name)

	var remediated metav1.Condition

	if reason != "" {
		status := metav1.ConditionFalse
		if reason == v1alpha1.ReasonSucceeded {
			status = metav1.ConditionTrue
		}

		remediated = v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, status, reason, "set by the spec")
	}

	Expect(record(ctx, incident, remediationStage, &v1alpha1.IncidentStatus{Remediation: &v1alpha1.RemediationStatus{
		RuleSet: "gpu-nodes/default", Action: reboot, Request: stage.RequestName(name)}}, remediated)).To(Succeed())
}

// remediated records the current condition Remediated, or Succeeded, with the generation of the Incident named name.
func remediated(ctx context.Context, name string) {
	incident := getIncident(ctx, name)

	condition := stage.CurrentCondition(incident, v1alpha1.ConditionRemediated)
	if condition.Type == "" {
		condition = v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded, "set by the spec")
	}

	Expect(record(ctx, incident, remediationStage,
		&v1alpha1.IncidentStatus{Remediation: incident.Status.Remediation}, condition)).To(Succeed())
}

// skippedRemediation records the condition Remediated Skipped with the generation of the Incident, and no section.
func skippedRemediation(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	Expect(record(ctx, incident, remediationStage, &v1alpha1.IncidentStatus{},
		v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
			"set by the spec"))).To(Succeed())
}

// keptRule is the rule of the revalidation sections that the specs record.
const keptRule = "gpu-nodes/default"

// drainedNode creates a Node, and its Incident with entries, quarantined, drained and remediated.
func drainedNode(ctx context.Context, entries func(node string) []v1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name, nil)
	createIncident(ctx, name, entries(name)...)
	quarantine(ctx, name)
	drain(ctx, name)
	remediated(ctx, name)

	return name
}

// rebootFailure is the failure of a node whose recovery ladder starts with a reboot of the node.
func rebootFailure(node string) []v1alpha1.IncidentEntry {
	return []v1alpha1.IncidentEntry{nodeFailure(node, reboot)}
}

// synced waits until the cache has the live Incident named name and its live request.
func synced(ctx context.Context, name string) {
	waitCached(ctx, &v1alpha1.Incident{}, name)
	waitCached(ctx, &v1alpha1.ValidationRequest{}, stage.RequestName(name))
}

// waitCached waits until the cache has the live object of the type of like named name, or has no such object.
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

// revalidatedOf returns the condition Revalidated of the Incident named name.
func revalidatedOf(ctx context.Context, name string) *metav1.Condition {
	return conditionOf(getIncident(ctx, name), v1alpha1.ConditionRevalidated)
}

// keptTests returns the tests of the revalidation section of the Incident named name.
func keptTests(ctx context.Context, name string) []string {
	if revalidation := getIncident(ctx, name).Status.Revalidation; revalidation != nil {
		return revalidation.Tests
	}

	return nil
}

// keptRuleSet returns the rule of the revalidation section of the Incident named name.
func keptRuleSet(ctx context.Context, name string) string {
	if revalidation := getIncident(ctx, name).Status.Revalidation; revalidation != nil {
		return revalidation.RuleSet
	}

	return ""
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

// setValidationPhase sets the phase and the results of the ValidationRequest named name, as the lifecycle stage does.
func setValidationPhase(ctx context.Context, name string, phase v1alpha1.ValidationPhase,
	results ...v1alpha1.ValidationResult) {
	request := validationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	request.Status.Phase = phase
	request.Status.Results = results
	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}

// decideOnce runs the pass that decides the validation of the resolved Incident named name, and returns the decision.
func decideOnce(ctx context.Context, r *Reconciler, name string) *v1alpha1.RevalidationStatus {
	existing := validationRequestsOf(ctx, name)
	start := time.Now().Truncate(time.Second)

	pass(ctx, r, name)

	incident := getIncident(ctx, name)
	decision := incident.Status.Revalidation
	Expect(decision).NotTo(BeNil())
	Expect(decision.Request).To(Equal(stage.RequestName(name)))
	Expect(decision.RuleSet).NotTo(BeEmpty())
	Expect(decision.Tests).NotTo(BeEmpty())
	Expect(decision.StartTime).NotTo(BeNil())
	Expect(decision.StartTime.Time).To(And(BeTemporally(">=", start), BeTemporally("<=", time.Now())))
	Expect(decision.ObservedGeneration).To(Equal(incident.Generation))
	Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(And(beCondition(metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, "Waiting for the ValidationRequest "+decision.Request),
		HaveField("ObservedGeneration", incident.Generation)), "the decision records InProgress")
	Expect(validationRequestsOf(ctx, name)).To(Equal(existing), "the decision changes no ValidationRequest")

	return decision
}

// startedRevalidation runs the passes that decide and create the ValidationRequest of the Incident named name.
func startedRevalidation(ctx context.Context, r *Reconciler, name string) *v1alpha1.ValidationRequest {
	decideOnce(ctx, r, name)

	pass(ctx, r, name)
	Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

	request := validationRequest(ctx, stage.RequestName(name))
	Expect(request).NotTo(BeNil())

	return request
}
