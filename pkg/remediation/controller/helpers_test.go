package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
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

// agent is the agent of the impacts of the specs: namespace/name of its service account.
const agent = "monitors/health-monitor"

// xidError is the reason of the impacts of the specs.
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

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// matchAll matches every entry.
func matchAll() incidentv1alpha1.Match {
	return incidentv1alpha1.Match{
		Any: []incidentv1alpha1.Rule{{Kind: incidentv1alpha1.RuleKindIncident, Expression: "true"}},
	}
}

// matchType matches the entries of the type.
func matchType(entryType incidentv1alpha1.IncidentType) incidentv1alpha1.Match {
	return incidentv1alpha1.Match{
		All: []incidentv1alpha1.Rule{{
			Kind:       incidentv1alpha1.RuleKindIncident,
			Expression: "incident.type == '" + string(entryType) + "'",
		}},
	}
}

// remediateRule is a rule whose remediation policy remediates the entries that match matches.
func remediateRule(name string, match incidentv1alpha1.Match) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:        name,
		Match:       match,
		Remediation: &incidentv1alpha1.RemediationPolicy{Enabled: true},
	}
}

// withTests returns rule with a revalidation policy that runs tests.
func withTests(rule incidentv1alpha1.PipelineRule, tests ...string) incidentv1alpha1.PipelineRule {
	rule.Revalidation = &incidentv1alpha1.RevalidationPolicy{Enabled: true}
	for _, test := range tests {
		rule.Revalidation.Tests = append(rule.Revalidation.Tests, incidentv1alpha1.ValidationTestReference{Name: test})
	}

	return rule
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

// cachedClient returns a client of the controller: the Incidents and Nodes from the suite cache, the rest from the API.
func cachedClient() client.Client {
	GinkgoHelper()

	kubeClient, err := client.New(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache: &client.CacheOptions{
			Reader:     suiteCache,
			DisableFor: []client.Object{&incidentv1alpha1.RemediationRequest{}, &incidentv1alpha1.ValidationRequest{}},
		},
	})
	Expect(err).NotTo(HaveOccurred())

	return kubeClient
}

// liveClient returns a client of the controller that reads the API server.
func liveClient() client.Client {
	GinkgoHelper()

	kubeClient, err := client.New(controllerConfig, client.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	return kubeClient
}

// newRemediation returns a remediation stage with policies, the cool-down of the specs, passiveClock and priority.
func newRemediation(
	policies *pipelinepolicy.Policies,
	passiveClock clock.PassiveClock,
	priority ...string,
) *Reconciler {
	kubeClient := cachedClient()

	return NewReconciler(
		kubeClient,
		liveClient(),
		policies,
		coolDown,
		priority,
		passiveClock,
	)
}

// laggingRemediation returns a remediation stage whose cache of the requests syncs now, and then gets no event.
func laggingRemediation(ctx context.Context, policies *pipelinepolicy.Policies) *Reconciler {
	GinkgoHelper()

	options := healthcache.OptionsFor(healthcache.NewPruningKeys(), nil, nil)
	options.Scheme = env.Scheme

	requestCache, err := ctrlcache.New(env.ManagerConfig, options)
	Expect(err).NotTo(HaveOccurred())

	for _, kind := range []client.Object{&incidentv1alpha1.RemediationRequest{}, &incidentv1alpha1.ValidationRequest{}} {
		_, err = requestCache.GetInformer(ctx, kind)
		Expect(err).NotTo(HaveOccurred())
	}

	cacheCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(stopped)

		Expect(requestCache.Start(cacheCtx)).To(Succeed())
	}()

	Expect(requestCache.WaitForCacheSync(ctx)).To(BeTrue())
	stop()
	Eventually(stopped).Should(BeClosed())

	kubeClient, err := client.New(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: laggingReader{requests: requestCache}},
	})
	Expect(err).NotTo(HaveOccurred())

	return NewReconciler(kubeClient, liveClient(), policies, coolDown, nil, clock.RealClock{})
}

// withoutStatusWrites takes the patch of the Incident status from the role of the controller, and returns the restore.
func withoutStatusWrites(ctx context.Context) func(context.Context) {
	GinkgoHelper()

	key := client.ObjectKey{Name: sharedtypes.ReleaseNamespace + "-" + serviceAccount}
	role := &rbacv1.ClusterRole{}
	Expect(env.Client.Get(ctx, key, role)).To(Succeed())

	rules := role.DeepCopy().Rules
	role.Rules = slices.DeleteFunc(role.Rules, func(rule rbacv1.PolicyRule) bool {
		return slices.Contains(rule.Resources, "incidents/status")
	})
	Expect(env.Client.Update(ctx, role)).To(Succeed())
	Eventually(func(g Gomega) bool { return mayWriteStatus(ctx, g) }).Should(BeFalse())

	restore := func(ctx context.Context) {
		restored := &rbacv1.ClusterRole{}
		Expect(env.Client.Get(ctx, key, restored)).To(Succeed())
		restored.Rules = rules
		Expect(env.Client.Update(ctx, restored)).To(Succeed())
		Eventually(func(g Gomega) bool { return mayWriteStatus(ctx, g) }).Should(BeTrue())
	}
	DeferCleanup(restore)

	return restore
}

// mayWriteStatus reports whether the ServiceAccount of the controller may patch the status of the Incidents.
func mayWriteStatus(ctx context.Context, g Gomega) bool {
	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User: serviceaccount.MakeUsername(sharedtypes.ReleaseNamespace, serviceAccount),
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Verb:        "patch",
				Group:       incidentv1alpha1.GroupVersion.Group,
				Resource:    "incidents",
				Subresource: "status",
			},
		},
	}
	g.Expect(env.Client.Create(ctx, review)).To(Succeed())

	return review.Status.Allowed
}

// startManager runs the remediation controller with policies in a manager with the chart RBAC until the spec ends.
func startManager(ctx context.Context, policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, &readiness.Criteria{}, nil)

	mgr, err := env.NewManager(options, serviceAccount)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).Error().NotTo(HaveOccurred())

	reconciler := NewReconciler(
		mgr.GetClient(),
		mgr.GetAPIReader(),
		policies,
		coolDown,
		nil,
		clock.RealClock{},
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

// createNode creates the Node named name, and deletes it after the spec.
func createNode(ctx context.Context, name string) {
	Expect(env.Client.Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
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

// createIncident creates the Incident of the Node named name with entries, and deletes it and its requests at the end.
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
		for _, remediationRequest := range remediationRequestsOf(ctx, name) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &remediationRequest))).To(Succeed())
		}

		for _, validationRequest := range validationRequestsOf(ctx, name) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &validationRequest))).To(Succeed())
		}

		unblocked := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Patch(
			ctx,
			unblocked,
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)),
		))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})
}

// nodeSelector selects the node nodeName.
func nodeSelector(nodeName string) incidentv1alpha1.EntitySelector {
	return incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName}
}

// gpu selects the GPU id.
func gpu(id string) incidentv1alpha1.EntitySelector {
	return incidentv1alpha1.EntitySelector{Kind: "gpu", Match: id}
}

// gpuImpact returns the unresolved impact on the GPU id, whose recovery ladder starts with action at scope.
func gpuImpact(id string, scope incidentv1alpha1.ScopeType, action string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Entity:         incidentv1alpha1.EntityOf(gpu(id)),
		Reason:         xidError,
		Agent:          agent,
		Revision:       1,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: scope, Action: action}},
	}
}

// nodeEntry is an unresolved entry of the node nodeName whose recovery ladder starts with action on the node.
func nodeEntry(nodeName, action string) incidentv1alpha1.IncidentEntry {
	return incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: ptr.To(nodeSelector(nodeName)),
		Impact: []incidentv1alpha1.Impact{{
			Reason:         xidError,
			Agent:          agent,
			Revision:       1,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: action}},
		}},
	}
}

// gpuEntry is an unresolved entry of the GPUs ids whose recovery ladders start with a reset of the GPU.
func gpuEntry(ids ...string) incidentv1alpha1.IncidentEntry {
	impacts := make([]incidentv1alpha1.Impact, 0, len(ids))
	for _, id := range ids {
		impacts = append(impacts, gpuImpact(id, incidentv1alpha1.ScopeDevice, reset))
	}

	return incidentv1alpha1.IncidentEntry{Type: incidentv1alpha1.IncidentTypeDeviceFailed, Impact: impacts}
}

// twoDeviceActions is an unresolved entry of the GPU id whose ladder resets the GPU, then runs its field diagnostics.
func twoDeviceActions(id string) incidentv1alpha1.IncidentEntry {
	entry := gpuEntry(id)
	entry.Impact[0].RecoveryLadder = append(
		entry.Impact[0].RecoveryLadder,
		incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
	)

	return entry
}

// deviceSteps returns count recovery steps on a device, with the actions <prefix>_1 to <prefix>_<count>.
func deviceSteps(prefix string, count int) []incidentv1alpha1.RecoveryStep {
	ladder := make([]incidentv1alpha1.RecoveryStep, 0, count)

	for number := 1; number <= count; number++ {
		ladder = append(ladder, incidentv1alpha1.RecoveryStep{
			Scope:  incidentv1alpha1.ScopeDevice,
			Action: fmt.Sprintf("%s_%d", prefix, number),
		})
	}

	return ladder
}

// rebootAfterReset is an unresolved entry of the GPUs ids whose ladders reset the GPU, and then reboot the node.
func rebootAfterReset(ids ...string) incidentv1alpha1.IncidentEntry {
	return withReboot(gpuEntry(ids...))
}

// withReboot returns entry with a reboot of the node after the ladder of each impact.
func withReboot(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i].RecoveryLadder = append(
			slices.Clone(entry.Impact[i].RecoveryLadder),
			incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNode, Action: reboot},
		)
	}

	return entry
}

// escalationOf is the Escalation request of the unresolved impact of the GPU id in the entry rebootAfterReset.
func escalationOf(id string) incidentv1alpha1.StageRequest {
	return incidentv1alpha1.StageRequest{
		Type:         incidentv1alpha1.StageRequestEscalation,
		IncidentType: incidentv1alpha1.IncidentTypeDeviceFailed,
		Agent:        agent,
		Entity:       incidentv1alpha1.EntityOf(gpu(id)),
		Reason:       xidError,
		Revision:     1,
	}
}

// copiesOf is the entry of the node nodeName with a copy of the impact of each GPU of ids, as the copies are written.
func copiesOf(nodeName string, ids ...string) incidentv1alpha1.IncidentEntry {
	entry := incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: ptr.To(nodeSelector(nodeName)),
	}
	for _, id := range ids {
		entry.Impact = append(entry.Impact, incidentv1alpha1.Impact{
			Entity:         incidentv1alpha1.EntityOf(gpu(id)),
			Reason:         xidError,
			Agent:          incidentv1alpha1.CopyAgent,
			Revision:       1,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: reboot}},
		})
	}

	return entry
}

// gpuDegraded is an unresolved degradation of the GPUs ids whose recovery ladders start with a reset of the GPU.
func gpuDegraded(ids ...string) incidentv1alpha1.IncidentEntry {
	entry := gpuEntry(ids...)
	entry.Type = incidentv1alpha1.IncidentTypeDeviceDegraded

	return entry
}

// resolved returns entry with each impact resolved, as the incident service writes it after the resolve of each impact.
func resolved(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i].Resolved = true
	}

	return entry
}

// unresolvedAgain returns entry with each impact unresolved again with the next revision, as the service writes it.
func unresolvedAgain(entry incidentv1alpha1.IncidentEntry) incidentv1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i].Resolved = false
		entry.Impact[i].Revision++
	}

	return entry
}

// resolvedOnValidation returns entry with the tests on each impact, whose pass resolves it, as the service does.
func resolvedOnValidation(entry incidentv1alpha1.IncidentEntry, tests ...string) incidentv1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i].ValidationTests = tests
	}

	return entry
}

// setEntries writes the entries of the Incident named name as the incident service does: a new generation.
func setEntries(ctx context.Context, name string, entries ...incidentv1alpha1.IncidentEntry) {
	incident := getIncident(ctx, name)
	incident.Spec.Incidents = entries
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// resolveAll resolves every impact of the Incident named name, as the incident service does when the impacts resolve.
func resolveAll(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	for i := range incident.Spec.Incidents {
		incident.Spec.Incidents[i] = resolved(incident.Spec.Incidents[i])
	}

	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// getIncident reads the Incident named name from the API server.
func getIncident(ctx context.Context, name string) *incidentv1alpha1.Incident {
	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())

	return incident
}

// recordStage records the condition of a stage with reason, True for Succeeded, at the generation of the Incident.
func recordStage(ctx context.Context, name, fieldOwner, conditionType, reason string) {
	incident := getIncident(ctx, name)

	incidentStatus := &incidentv1alpha1.IncidentStatus{
		Drain: &incidentv1alpha1.DrainStatus{
			Plan: &incidentv1alpha1.DrainPlan{},
		},
	}

	switch fieldOwner {
	case sharedtypes.QuarantineController:
		incidentStatus = &incidentv1alpha1.IncidentStatus{
			Quarantine: &incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"},
		}
	case sharedtypes.LogCollectorController:
		incidentStatus = &incidentv1alpha1.IncidentStatus{
			LogCollection: &incidentv1alpha1.LogCollectionStatus{Rule: "gpu-failures"},
		}
	}

	_, err := stage.Record(
		ctx,
		env.Client,
		incident,
		fieldOwner,
		incidentStatus,
		incidentv1alpha1.StageCondition(incident, conditionType, reason, "set by the spec"),
	)
	Expect(err).NotTo(HaveOccurred())
}

// collectLogs records LogCollected Succeeded at the generation of the Incident named name, as the logcollector does.
func collectLogs(ctx context.Context, name string) {
	recordStage(
		ctx,
		name,
		sharedtypes.LogCollectorController,
		incidentv1alpha1.ConditionLogCollected,
		incidentv1alpha1.ReasonSucceeded,
	)
}

// drainedNode creates a Node and its Incident with entries, quarantined, with the logs collected at its generation.
func drainedNode(ctx context.Context, entries func(nodeName string) []incidentv1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name)
	createIncident(ctx, name, entries(name)...)
	recordStage(
		ctx,
		name,
		sharedtypes.QuarantineController,
		incidentv1alpha1.ConditionQuarantined,
		incidentv1alpha1.ReasonSucceeded,
	)
	collectLogs(ctx, name)

	return name
}

// rebootEntries is the entry of a node whose recovery ladder starts with a reboot of the node.
func rebootEntries(nodeName string) []incidentv1alpha1.IncidentEntry {
	return []incidentv1alpha1.IncidentEntry{nodeEntry(nodeName, reboot)}
}

// rebootThenSupport is the entry of a node whose ladder reboots the node, then calls the support.
func rebootThenSupport(nodeName string) []incidentv1alpha1.IncidentEntry {
	entry := nodeEntry(nodeName, reboot)
	entry.Impact[0].RecoveryLadder = append(
		entry.Impact[0].RecoveryLadder,
		incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNode, Action: contactSupport},
	)

	return []incidentv1alpha1.IncidentEntry{entry}
}

// laterSupportEntries is rebootEntries with a later impact on the node whose recovery is a call to the support.
func laterSupportEntries(nodeName string) []incidentv1alpha1.IncidentEntry {
	entry := nodeEntry(nodeName, reboot)
	support := entry.Impact[0]
	support.Reason = "Xid80"
	support.RecoveryLadder = []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: contactSupport}}
	entry.Impact = append(entry.Impact, support)

	return []incidentv1alpha1.IncidentEntry{entry}
}

// gpuEntries returns entries for each node, for a table whose entries name GPUs only.
func gpuEntries(entries ...incidentv1alpha1.IncidentEntry) func(nodeName string) []incidentv1alpha1.IncidentEntry {
	return func(string) []incidentv1alpha1.IncidentEntry { return entries }
}

// markDeleted deletes the Incident named name while a finalizer keeps it until the spec ends.
func markDeleted(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, "example.com/hold")
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
	Expect(env.Client.Delete(ctx, incident)).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil())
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

// startPlan runs the two reconciles of a new plan: the first records the plan, and the second starts its steps.
func startPlan(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	mustReconcile(ctx, reconciler, name)
	mustReconcile(ctx, reconciler, name)
}

// mustReconcile runs one reconcile that must not fail, and returns its result.
func mustReconcile(ctx context.Context, reconciler *Reconciler, name string) reconcile.Result {
	GinkgoHelper()

	result, err := reconcileOnce(ctx, reconciler, name)
	Expect(err).NotTo(HaveOccurred())

	return result
}

// expectNoWrite reconciles the Incident named name once, and checks that it writes nothing and creates no request.
func expectNoWrite(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	before := getIncident(ctx, name)

	mustReconcile(ctx, reconciler, name)

	Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "no write")
	Expect(remediationRequestsOf(ctx, name)).To(BeEmpty(), "no RemediationRequest")
}

// remediatedOf returns the condition Remediated of the Incident named name.
func remediatedOf(ctx context.Context, name string) *metav1.Condition {
	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, incidentv1alpha1.ConditionRemediated)
}

// remediationStatus returns the remediation status of the Incident named name.
func remediationStatus(ctx context.Context, name string) *incidentv1alpha1.RemediationStatus {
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

// getRemediationRequest reads the RemediationRequest named name from the API server, or returns nil when there is none.
func getRemediationRequest(ctx context.Context, name string) *incidentv1alpha1.RemediationRequest {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, remediationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return remediationRequest
}

// getValidationRequest reads the ValidationRequest named name from the API server, or returns nil when there is none.
func getValidationRequest(ctx context.Context, name string) *incidentv1alpha1.ValidationRequest {
	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, validationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return validationRequest
}

// coolOffOf returns the condition CoolOff of the RemediationRequest named name, or nil when it has none.
func coolOffOf(ctx context.Context, name string) *metav1.Condition {
	remediationRequest := getRemediationRequest(ctx, name)
	Expect(remediationRequest).NotTo(BeNil())

	return meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionCoolOff)
}

// remediationRequestsOf returns the RemediationRequests that the Incident named name controls.
func remediationRequestsOf(ctx context.Context, name string) []incidentv1alpha1.RemediationRequest {
	incident := &incidentv1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
	}

	list := &incidentv1alpha1.RemediationRequestList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var controlled []incidentv1alpha1.RemediationRequest

	for _, remediationRequest := range list.Items {
		if metav1.IsControlledBy(&remediationRequest, incident) {
			controlled = append(controlled, remediationRequest)
		}
	}

	return controlled
}

// validationRequestsOf returns the ValidationRequests that the Incident named name controls.
func validationRequestsOf(ctx context.Context, name string) []incidentv1alpha1.ValidationRequest {
	incident := &incidentv1alpha1.Incident{}
	if err := env.Client.Get(ctx, client.ObjectKey{Name: name}, incident); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
	}

	list := &incidentv1alpha1.ValidationRequestList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var controlled []incidentv1alpha1.ValidationRequest

	for _, validationRequest := range list.Items {
		if metav1.IsControlledBy(&validationRequest, incident) {
			controlled = append(controlled, validationRequest)
		}
	}

	return controlled
}

// reportRemediationRequest sets Accepted and Succeeded on the RemediationRequest named name, as its plugin does.
func reportRemediationRequest(
	ctx context.Context,
	name string,
	accepted metav1.ConditionStatus,
	succeeded metav1.ConditionStatus,
	message string,
) {
	remediationRequest := getRemediationRequest(ctx, name)
	Expect(remediationRequest).NotTo(BeNil())

	now := metav1.Now()
	remediationRequest.Status.Conditions = []metav1.Condition{{
		Type:               incidentv1alpha1.ConditionAccepted,
		Status:             accepted,
		Reason:             "Checked",
		Message:            message,
		LastTransitionTime: now,
	}}

	if succeeded != "" {
		remediationRequest.Status.Conditions = append(remediationRequest.Status.Conditions, metav1.Condition{
			Type:               incidentv1alpha1.ConditionSucceeded,
			Status:             succeeded,
			Reason:             "Done",
			Message:            message,
			LastTransitionTime: now,
		})
	}

	Expect(env.Client.Status().Update(ctx, remediationRequest)).To(Succeed())
}

// remediationSucceeded plays the remediation plugin that accepted the request and reports the end of its action.
func remediationSucceeded(ctx context.Context, name string) {
	reportRemediationRequest(ctx, name, metav1.ConditionTrue, metav1.ConditionTrue, "The action ended")
}

// incidentRefOf returns the reference of a request to the Incident name: the group of the CRDs, the kind Incident.
func incidentRefOf(name string) corev1.TypedObjectReference {
	return corev1.TypedObjectReference{
		APIGroup: ptr.To(incidentv1alpha1.GroupVersion.Group),
		Kind:     incidentv1alpha1.IncidentKind,
		Name:     name,
	}
}

// removeFinalizers removes the finalizers of the RemediationRequest named name, so that its delete can end.
func removeFinalizers(ctx context.Context, name string) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(client.IgnoreNotFound(env.Client.Patch(
		ctx,
		remediationRequest,
		client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)),
	))).To(Succeed())
}

// endValidation sets the phase of the ValidationRequest named name and its results, as the validation controller does.
func endValidation(
	ctx context.Context,
	name string,
	phase incidentv1alpha1.ValidationPhase,
	results ...incidentv1alpha1.ValidationResult,
) {
	validationRequest := getValidationRequest(ctx, name)
	Expect(validationRequest).NotTo(BeNil())

	validationRequest.Status.Phase = phase
	validationRequest.Status.Results = results
	Expect(env.Client.Status().Update(ctx, validationRequest)).To(Succeed())
}

// failValidation remediates GPU-0 of the Incident name with reconciler, resolves its impact, and fails its validation.
func failValidation(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	resolvedAfterSuccess(ctx, reconciler, name)
	mustReconcile(ctx, reconciler, name)

	requestName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
	failed := incidentv1alpha1.ValidationResult{
		Target:    name,
		Test:      dcgmDiag,
		Outcome:   incidentv1alpha1.ValidationOutcomeFailed,
		ErrorCode: "E1",
		Message:   "diag failed",
	}
	endValidation(ctx, requestName, incidentv1alpha1.ValidationPhaseFailed, failed)
	mustReconcile(ctx, reconciler, name)
}

// resolvedAfterSuccess remediates the Incident name with reconciler, ends its requests, and resolves its entries.
func resolvedAfterSuccess(ctx context.Context, reconciler *Reconciler, name string) {
	GinkgoHelper()

	startPlan(ctx, reconciler, name)

	for _, remediationRequest := range remediationRequestsOf(ctx, name) {
		remediationSucceeded(ctx, remediationRequest.Name)
	}

	mustReconcile(ctx, reconciler, name)
	resolveAll(ctx, name)
}

// afterCoolDown returns a clock one minute after the end of the cool-down of a request that succeeds now.
func afterCoolDown() *testingclock.FakePassiveClock {
	return testingclock.NewFakePassiveClock(time.Now().Add(coolDown + time.Minute))
}
