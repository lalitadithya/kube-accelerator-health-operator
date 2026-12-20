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
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// reboot is the action of the recovery ladders of the specs, which reboots the node.
const reboot = "REBOOT"

// coolDown is the cool-down of the specs.
const coolDown = time.Minute

// The field managers of the other stages, with which the specs record the sections of these stages.
const (
	// quarantineStage is the field manager of the quarantine stage.
	quarantineStage = "quarantine"
	// drainStage is the field manager of the drain stage.
	drainStage = "drainer"
)

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return prefix + "-" + utilrand.String(6)
}

// matchAll matches every failure.
func matchAll() v1alpha1.Match {
	return v1alpha1.Match{Any: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: "true"}}}
}

// remediateRule is a rule whose remediation section remediates the failures that match matches.
func remediateRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name, Match: match, Remediation: &v1alpha1.RemediationSection{Enabled: true}}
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

// startManager runs the remediation controller with policies in a manager until the end of the spec.
func startManager(ctx context.Context, policies *pipelinepolicy.Policies) {
	options := env.ManagerOptions()
	options.Cache = healthcache.RemediationView(nodecache.NewPruningKeys())

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	r := NewReconciler(mgr.GetClient(), policies, remediationrequests.NewClient(mgr.GetClient(), mgr.GetScheme()),
		validationrequests.NewClient(mgr.GetClient(), mgr.GetScheme()), coolDown, clock.RealClock{})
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

// createIncident creates the Incident named name with entries, and deletes it and its requests after the spec.
func createIncident(ctx context.Context, name string, entries ...v1alpha1.IncidentEntry) {
	incident := &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.IncidentSpec{Incidents: entries},
	}
	Expect(env.Client.Create(ctx, incident)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		for _, request := range requestsOf(ctx, name) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &request))).To(Succeed())
		}

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})
}

// nodeSelector selects the node named node.
func nodeSelector(node string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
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

// drainedNode creates a Node and its Incident with a reboot failure, quarantined and drained at its generation.
func drainedNode(ctx context.Context) string {
	name := uniqueName("node")
	createNode(ctx, name)
	createIncident(ctx, name, nodeFailure(name, reboot))

	for _, stageCondition := range []struct {
		fieldOwner    string
		conditionType string
		section       func(generation int64) *v1alpha1.IncidentStatus
	}{
		{quarantineStage, v1alpha1.ConditionQuarantined, func(generation int64) *v1alpha1.IncidentStatus {
			return &v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: generation}}
		}},
		{drainStage, v1alpha1.ConditionDrained, func(generation int64) *v1alpha1.IncidentStatus {
			return &v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{},
				ObservedGeneration: generation}}
		}},
	} {
		incident := getIncident(ctx, name)
		_, err := stage.Record(ctx, env.Client, incident, stageCondition.fieldOwner,
			stageCondition.section(incident.Generation), v1alpha1.StageCondition(incident,
				stageCondition.conditionType, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "set by the spec"))
		Expect(err).NotTo(HaveOccurred())
	}

	return name
}

// remediatedOf returns the condition Remediated of the Incident named name.
func remediatedOf(ctx context.Context, name string) *metav1.Condition {
	return meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionRemediated)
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

// remediationSucceeded plays the remediation plugin that accepted the request and reports the end of its action.
func remediationSucceeded(ctx context.Context, name string) {
	request := remediationRequest(ctx, name)
	Expect(request).NotTo(BeNil())

	now := metav1.Now()
	request.Status.Conditions = []metav1.Condition{
		{Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionTrue, Reason: "Accepted",
			Message: "Rebooting the node", LastTransitionTime: now},
		{Type: v1alpha1.ConditionSucceeded, Status: metav1.ConditionTrue, Reason: "Rebooted",
			Message: "The node rebooted", LastTransitionTime: now},
	}
	Expect(env.Client.Status().Update(ctx, request)).To(Succeed())
}
