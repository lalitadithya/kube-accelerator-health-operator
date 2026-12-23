package controller

import (
	"context"
	"slices"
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
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// The actions of the recovery ladders of the specs.
const (
	// reboot is the action that reboots the node.
	reboot = "REBOOT"
	// reset is the action that resets a device.
	reset = "COMPONENT_RESET"
	// contactSupport is the action that asks the support to repair the node.
	contactSupport = "CONTACT_SUPPORT"
	// fieldDiag is the action that runs the field diagnostics of a device.
	fieldDiag = "RUN_FIELDDIAG"
)

// agent is the reporter that owns the impacts of the specs: namespace/name of its service account.
const agent = "monitors/health-monitor"

// copyAgent is the agent of the copies of the incident controller: namespace/name of its service account.
const copyAgent = "kube-accelerator-health-operator/incident-controller"

// xidError is the reason of the faults of the specs.
const xidError = "XidError"

// holdFinalizer keeps a deleted request until the spec removes it, as the finalizer of a plugin does.
const holdFinalizer = "example.com/hold"

// The validation tests of the specs: of the rules, and of the agent.
const (
	// dcgmDiag is the validation test of the rules.
	dcgmDiag = "dcgm-diag"
	// gpuBurn is a validation test that the agent asks for.
	gpuBurn = "gpu-burn"
	// bandwidth is a second validation test that the agent asks for.
	bandwidth = "nvbandwidth"
)

// coolDown is the cool-down of the specs.
const coolDown = time.Minute

// The field managers of the other stages, with which the specs record the sections of these stages.
const (
	// quarantineStage is the field manager of the quarantine stage.
	quarantineStage = "quarantine"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
	// logCollectionStage is the field manager of the log collection stage.
	logCollectionStage = "logcollector"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// matchAll matches every failure.
func matchAll() v1alpha1.Match {
	return v1alpha1.Match{Any: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: "true"}}}
}

// matchType matches the failures of the type.
func matchType(failureType v1alpha1.IncidentType) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
		Expression: "incident.type == '" + string(failureType) + "'"}}}
}

// remediateRule is a rule whose remediation section remediates the failures that match matches.
func remediateRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Remediation: &v1alpha1.RemediationSection{Enabled: true}}
}

// withTests returns rule with a revalidation section that runs tests.
func withTests(rule v1alpha1.PipelineRule, tests ...string) v1alpha1.PipelineRule {
	rule.Revalidation = &v1alpha1.RevalidationSection{Enabled: true}
	for _, test := range tests {
		rule.Revalidation.Tests = append(rule.Revalidation.Tests, v1alpha1.ValidationTestReference{Name: test})
	}

	return rule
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

// cachedClient returns a client that reads the Incidents and the Nodes from the suite cache, the rest from the API.
func cachedClient() client.Client {
	GinkgoHelper()

	c, err := client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{
		Reader:     suiteCache,
		DisableFor: []client.Object{&v1alpha1.RemediationRequest{}, &v1alpha1.ValidationRequest{}},
	}})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// newRemediation returns a remediation stage with policies, the cool-down of the specs, clk and the priority list.
func newRemediation(policies *pipelinepolicy.Policies, clk clock.PassiveClock, priority ...string) *Reconciler {
	c := cachedClient()

	return NewReconciler(c, policies, remediationrequests.NewClient(c), validationrequests.NewClient(c), coolDown,
		priority, clk)
}

// startManager runs the remediation controller with policies in a manager until the end of the spec.
func startManager(ctx context.Context, policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, nil, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	r := NewReconciler(mgr.GetClient(), policies, remediationrequests.NewClient(mgr.GetClient()),
		validationrequests.NewClient(mgr.GetClient()), coolDown, nil, clock.RealClock{})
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

// createNode creates the Node named name, and deletes it after the spec.
func createNode(ctx context.Context, name string) {
	Expect(env.Client.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
			To(Succeed())
	})
}

// createIncident creates the Incident of the Node named name with entries, and deletes it and its requests at the end.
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
		for _, request := range requestsOf(ctx, name) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &request))).To(Succeed())
		}

		for _, validation := range validationsOf(ctx, name) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &validation))).To(Succeed())
		}

		unblocked := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Patch(ctx, unblocked,
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})
}

// nodeSelector selects the node named node.
func nodeSelector(node string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
}

// gpu selects the GPU id.
func gpu(id string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "gpu", Match: id}
}

// gpuImpact returns the open impact on the GPU id, whose recovery ladder starts with action at scope.
func gpuImpact(id string, scope v1alpha1.ScopeType, action string) v1alpha1.Impact {
	return v1alpha1.Impact{Entity: v1alpha1.EntityOf(gpu(id)), Reason: xidError, Agent: agent,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: scope, Action: action}}}
}

// nodeFailure is an open failure of the node named node whose recovery ladder starts with action on the node.
func nodeFailure(node, action string) v1alpha1.IncidentEntry {
	return v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Selector: ptr.To(nodeSelector(node)),
		Impact: []v1alpha1.Impact{{Reason: xidError, Agent: agent,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: action}}}}}
}

// gpuFailure is an open failure of the GPUs ids whose recovery ladders start with a reset of the GPU.
func gpuFailure(ids ...string) v1alpha1.IncidentEntry {
	impacts := make([]v1alpha1.Impact, 0, len(ids))
	for _, id := range ids {
		impacts = append(impacts, gpuImpact(id, v1alpha1.ScopeDevice, reset))
	}

	return v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: impacts}
}

// twoDeviceActions is an open failure of the GPU id whose ladder resets the GPU, then runs its field diagnostics.
func twoDeviceActions(id string) v1alpha1.IncidentEntry {
	failure := gpuFailure(id)
	failure.Impact[0].RecoveryLadder = append(failure.Impact[0].RecoveryLadder,
		v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeDevice, Action: fieldDiag})

	return failure
}

// rebootAfterReset is an open failure of the GPUs ids whose ladders reset the GPU, and then reboot the node.
func rebootAfterReset(ids ...string) v1alpha1.IncidentEntry {
	return withReboot(gpuFailure(ids...))
}

// withReboot returns failure with a reboot of the node after the ladder of each impact.
func withReboot(failure v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	failure.Impact = slices.Clone(failure.Impact)
	for i := range failure.Impact {
		failure.Impact[i].RecoveryLadder = append(slices.Clone(failure.Impact[i].RecoveryLadder),
			v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: reboot})
	}

	return failure
}

// escalationOf is the Escalation request of the open impact of the GPU id in the failure rebootAfterReset.
func escalationOf(id string) v1alpha1.StageRequest {
	return v1alpha1.StageRequest{Type: v1alpha1.StageRequestEscalation, IncidentType: v1alpha1.IncidentTypeDeviceFailed,
		Agent: agent, Entity: v1alpha1.EntityOf(gpu(id)), Reason: xidError}
}

// copiesOf is the failure of the node named node with a copy of the fault of each GPU ids, as the copies are written.
func copiesOf(node string, ids ...string) v1alpha1.IncidentEntry {
	failure := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Selector: ptr.To(nodeSelector(node))}
	for _, id := range ids {
		failure.Impact = append(failure.Impact, v1alpha1.Impact{Entity: v1alpha1.EntityOf(gpu(id)), Reason: xidError,
			Agent: copyAgent, RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}}})
	}

	return failure
}

// gpuDegraded is an open degradation of the GPUs ids whose recovery ladders start with a reset of the GPU.
func gpuDegraded(ids ...string) v1alpha1.IncidentEntry {
	failure := gpuFailure(ids...)
	failure.Type = v1alpha1.IncidentTypeDeviceDegraded

	return failure
}

// resolved returns failure with each impact resolved, as the incident service writes it after the end of each fault.
func resolved(failure v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	failure.Impact = slices.Clone(failure.Impact)
	for i := range failure.Impact {
		failure.Impact[i].Resolved = true
	}

	return failure
}

// resolvedOnValidation returns failure with the tests on each impact, whose pass resolves it, as the service does.
func resolvedOnValidation(failure v1alpha1.IncidentEntry, tests ...string) v1alpha1.IncidentEntry {
	failure.Impact = slices.Clone(failure.Impact)
	for i := range failure.Impact {
		failure.Impact[i].ValidationTests = tests
	}

	return failure
}

// setEntries writes the failures of the Incident named name as the incident service does: a new generation.
func setEntries(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every impact of the Incident named name, as the incident service does when the faults end.
func resolveAll(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	for i := range incident.Spec.Incidents {
		incident.Spec.Incidents[i] = resolved(incident.Spec.Incidents[i])
	}

	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *v1alpha1.Incident {
	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// recordStage records the condition of a stage with reason, True for Succeeded, at the generation of the Incident.
func recordStage(ctx context.Context, name, fieldOwner, conditionType, reason string) {
	incident := getIncident(ctx, name)

	status := metav1.ConditionFalse
	if reason == v1alpha1.ReasonSucceeded {
		status = metav1.ConditionTrue
	}

	section := &v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{},
		ObservedGeneration: incident.Generation}}

	switch fieldOwner {
	case quarantineStage:
		section = &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: incident.Generation}}
	case logCollectionStage:
		section = &v1alpha1.IncidentStatus{
			LogCollection: &v1alpha1.LogCollectionStatus{ObservedGeneration: incident.Generation}}
	}

	_, err := stage.Record(ctx, env.Client, incident, fieldOwner, section,
		v1alpha1.StageCondition(incident, conditionType, status, reason, "set by the spec"))
	Expect(err).NotTo(HaveOccurred())
}

// collectLogs records LogCollected Succeeded at the generation of the Incident named name, as the logcollector does.
func collectLogs(ctx context.Context, name string) {
	recordStage(ctx, name, logCollectionStage, v1alpha1.ConditionLogCollected, v1alpha1.ReasonSucceeded)
}

// drainedNode creates a Node and its Incident with entries, quarantined, with the logs collected at its generation.
func drainedNode(ctx context.Context, entries func(node string) []v1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name)
	createIncident(ctx, name, entries(name)...)
	recordStage(ctx, name, quarantineStage, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded)
	collectLogs(ctx, name)

	return name
}

// rebootFailure is the failure of a node whose recovery ladder starts with a reboot of the node.
func rebootFailure(node string) []v1alpha1.IncidentEntry {
	return []v1alpha1.IncidentEntry{nodeFailure(node, reboot)}
}

// rebootThenSupport is the failure of a node whose ladder reboots the node, then calls the support.
func rebootThenSupport(node string) []v1alpha1.IncidentEntry {
	failure := nodeFailure(node, reboot)
	failure.Impact[0].RecoveryLadder = append(failure.Impact[0].RecoveryLadder,
		v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: contactSupport})

	return []v1alpha1.IncidentEntry{failure}
}

// laterSupportFailure is rebootFailure with a later impact on the node whose recovery is a call to the support.
func laterSupportFailure(node string) []v1alpha1.IncidentEntry {
	failure := nodeFailure(node, reboot)
	support := failure.Impact[0]
	support.Reason = "Xid80"
	support.RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: contactSupport}}
	failure.Impact = append(failure.Impact, support)

	return []v1alpha1.IncidentEntry{failure}
}

// gpuEntries returns entries for each node, for a table whose failures name GPUs only.
func gpuEntries(entries ...v1alpha1.IncidentEntry) func(node string) []v1alpha1.IncidentEntry {
	return func(string) []v1alpha1.IncidentEntry { return entries }
}

// markDeleted deletes the Incident named name while a finalizer keeps it until the spec ends.
func markDeleted(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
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

// expectNoWrite runs one pass for the Incident named name, and checks that it writes nothing and creates no request.
func expectNoWrite(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	before := getIncident(ctx, name)

	mustPass(ctx, r, name)

	Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
	Expect(requestsOf(ctx, name)).To(BeEmpty(), "no RemediationRequest")
}

// remediatedOf returns the condition Remediated of the Incident named name.
func remediatedOf(ctx context.Context, name string) *metav1.Condition {
	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionRemediated)
}

// sectionOf returns the remediation section of the Incident named name.
func sectionOf(ctx context.Context, name string) *v1alpha1.RemediationStatus {
	return getIncident(ctx, name).Status.Remediation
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

// coolOffOf returns the condition CoolOff of the RemediationRequest named name, or nil when it has none.
func coolOffOf(ctx context.Context, name string) *metav1.Condition {
	request := remediationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	return meta.FindStatusCondition(request.Status.Conditions, v1alpha1.ConditionCoolOff)
}

// requestsOf returns the RemediationRequests that the Incident named name controls.
func requestsOf(ctx context.Context, name string) []v1alpha1.RemediationRequest {
	incident := &v1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); apierrors.IsNotFound(err) {
		return nil
	}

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

// validationsOf returns the ValidationRequests that the Incident named name controls.
func validationsOf(ctx context.Context, name string) []v1alpha1.ValidationRequest {
	incident := &v1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); apierrors.IsNotFound(err) {
		return nil
	}

	list := &v1alpha1.ValidationRequestList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var controlled []v1alpha1.ValidationRequest

	for _, request := range list.Items {
		if metav1.IsControlledBy(&request, incident) {
			controlled = append(controlled, request)
		}
	}

	return controlled
}

// reportRequest sets the conditions Accepted and Succeeded of the RemediationRequest named name, as its plugin does.
func reportRequest(ctx context.Context, name string, accepted, succeeded metav1.ConditionStatus, message string) {
	request := remediationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	now := metav1.Now()
	request.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionAccepted, Status: accepted,
		Reason: "Checked", Message: message, LastTransitionTime: now}}

	if succeeded != "" {
		request.Status.Conditions = append(request.Status.Conditions, metav1.Condition{
			Type: v1alpha1.ConditionSucceeded, Status: succeeded, Reason: "Done", Message: message,
			LastTransitionTime: now})
	}

	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}

// remediationSucceeded plays the remediation plugin that accepted the request and reports the end of its action.
func remediationSucceeded(ctx context.Context, name string) {
	reportRequest(ctx, name, metav1.ConditionTrue, metav1.ConditionTrue, "The action ended")
}

// createRequestOf creates the RemediationRequest named name of action on target, which the Incident owner controls.
func createRequestOf(ctx context.Context, owner, name string, target v1alpha1.EntitySelector, action string) {
	request := &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.RemediationRequestSpec{ImpactSelector: target, RecoveryAction: action}}
	Expect(controllerutil.SetControllerReference(getIncident(ctx, owner), request, env.Scheme)).To(Succeed())
	Expect(env.Client.Create(ctx, request)).To(Succeed())
}

// release removes the finalizers of the RemediationRequest named name, so that its delete can end.
func release(ctx context.Context, name string) {
	request := &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(client.IgnoreNotFound(env.Client.Patch(ctx, request,
		client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))).To(Succeed())
}

// endValidation sets the phase of the ValidationRequest named name and its results, as the lifecycle stage does.
func endValidation(ctx context.Context, name string, phase v1alpha1.ValidationPhase,
	results ...v1alpha1.ValidationResult) {
	request := validationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	request.Status.Phase = phase
	request.Status.Results = results
	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}

// failValidation remediates the GPU-0 of the Incident name with r, resolves its fault, and fails its validation.
func failValidation(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	resolvedAfterSuccess(ctx, r, name)
	mustPass(ctx, r, name)
	endValidation(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset), v1alpha1.ValidationPhaseFailed,
		v1alpha1.ValidationResult{Target: name, Test: dcgmDiag, Outcome: v1alpha1.ValidationOutcomeFailed,
			ErrorCode: "E1", Message: "diag failed"})
	mustPass(ctx, r, name)
}

// resolvedAfterSuccess remediates the failures of the Incident name with r, ends its requests, and resolves them.
func resolvedAfterSuccess(ctx context.Context, r *Reconciler, name string) {
	GinkgoHelper()

	mustPass(ctx, r, name)

	for _, request := range requestsOf(ctx, name) {
		remediationSucceeded(ctx, request.Name)
	}

	mustPass(ctx, r, name)
	resolveAll(ctx, name)
}

// afterCoolDown returns a clock one minute after the end of the cool-down of a request that succeeds now.
func afterCoolDown() *clocktesting.FakePassiveClock {
	return clocktesting.NewFakePassiveClock(time.Now().Add(coolDown + time.Minute))
}
