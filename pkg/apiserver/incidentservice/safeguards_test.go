package incidentservice

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// breakerName is the name of the circuit breaker of each policy of the specs with a breaker.
const breakerName = "nodes"

// reasonRule returns a rule of the quarantine stage that matches the failures of the reason. One incident with the
// reason makes it match.
func reasonRule(name, reason string) v1alpha1.PipelineRule {
	return expressionRule(name, "incident.impact.exists(i, '"+reason+"' in i.reasons)")
}

// twoGPUs is a rule expression that matches a failure of two or more GPUs: it needs two incidents.
const twoGPUs = "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"

// createPolicy creates a PipelinePolicy with the rules, and deletes it after the spec. With withBreaker, the policy
// has the circuit breaker breakerName.
func createPolicy(ctx context.Context, withBreaker bool, rules ...v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	GinkgoHelper()

	policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec: v1alpha1.PipelinePolicySpec{Rules: rules}}
	if withBreaker {
		policy.Spec.CircuitBreakers = []v1alpha1.CircuitBreaker{{Name: breakerName,
			MaxQuarantinedInWindow: ptr.To(intstr.FromString("50%"))}}
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// startSafeguards reads the PipelinePolicies, as the apiserver does at its start, and starts the watch of the
// ConfigMaps of a new namespace. It returns the safeguards and the namespace. The watch stops after the spec.
func startSafeguards(ctx context.Context) (*Safeguards, string) {
	GinkgoHelper()

	namespace := uniqueName("breakers")
	Expect(env.Client.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})).To(Succeed())

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	watch := NewBreakerWatch(env.Clientset, namespace)
	watchCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		watch.Run(watchCtx)
	}()

	DeferCleanup(func() {
		stop()
		Eventually(done).Should(BeClosed())
	})

	Eventually(watch.HasSynced).Should(BeTrue())

	return NewSafeguards(policies, watch), namespace
}

// setBreakerState writes the state to the ConfigMap of the breaker of the policy, as the quarantine stage does, and
// waits until the safeguards see it.
func setBreakerState(ctx context.Context, safeguards *Safeguards, namespace string, policy *v1alpha1.PipelinePolicy,
	state breaker.State) {
	GinkgoHelper()

	configMap := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: namespace,
		Name: breaker.ConfigMapName(policy.Name, breakerName)}}

	_, err := writeConfigMap(ctx, configMap, map[string]string{breaker.StatusKey: string(state)})
	Expect(err).NotTo(HaveOccurred())

	Eventually(func() bool {
		return safeguards.states.Tripped(configMap.Name)
	}).Should(Equal(state == breaker.StateTripped))
}

// writeConfigMap creates the ConfigMap with the data, or updates its data. It reports whether it created it.
func writeConfigMap(ctx context.Context, configMap *corev1.ConfigMap,
	data map[string]string) (bool, error) {
	err := env.Client.Get(ctx, client.ObjectKeyFromObject(configMap), configMap)
	if apierrors.IsNotFound(err) {
		configMap.Data = data

		return true, env.Client.Create(ctx, configMap)
	}

	if err != nil {
		return false, err
	}

	configMap.Data = data

	return false, env.Client.Update(ctx, configMap)
}

// droppedOf returns the count of the dropped incidents of the reason, in the metric of the service.
func droppedOf(reason string) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(droppedIncidents.WithLabelValues(reason))
	Expect(err).NotTo(HaveOccurred())

	return value
}

// expectNoIncident checks that the API server has no Incident named name.
func expectNoIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
		To(BeTrue())
}

// deviceFailure is a critical failure of the GPU of the node, with the reason, as a health check reports it.
func deviceFailure(node, gpu, reason string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "GPU",
			Identifier: &incidentv1.Impact_Id{Id: gpu}, Node: node},
		Agent:  "health-check",
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
		},
	}
}

// deviceWarning is deviceFailure with the status WARNING: a failure of the type DeviceDegraded.
func deviceWarning(node, gpu, reason string) *incidentv1.Incident {
	incident := deviceFailure(node, gpu, reason)
	incident.Status = incidentv1.IncidentStatus_WARNING

	return incident
}

// expressionRule returns a rule of the quarantine stage that matches the failures for which the expression is true.
func expressionRule(name, expression string) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{Name: name,
		Match:      v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}},
		Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}
}

// failureOfType returns the failure of the type of the Incident, or nil.
func failureOfType(incident *v1alpha1.Incident, incidentType v1alpha1.IncidentType) *v1alpha1.IncidentEntry {
	for i := range incident.Spec.Incidents {
		if incident.Spec.Incidents[i].Type == incidentType {
			return &incident.Spec.Incidents[i]
		}
	}

	return nil
}

var _ = Describe("The safeguards of the incident path", func() {
	It("drop an incident that no rule of any stage can select: no Incident, a report, and a success",
		func(ctx SpecContext) {
			createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("no-rule")
			createNode(ctx, name)
			cleanupIncident(name)

			before := droppedOf(dropNoRule)
			dropped := failure(name, "UnknownCheck")
			Expect(report(ctx, NewIncidentService(env.Client, env.Client, true, safeguards), dropped)).To(Succeed())

			expectNoIncident(ctx, name)
			// The batch wrote no Incident, so the reply waited for the report.
			expectReport(ctx, dropped)
			Expect(droppedOf(dropNoRule)).To(Equal(before + 1))
		})

	It("keep an incident that a rule of any stage selects, also a rule with only a section of another stage",
		func(ctx SpecContext) {
			remediationOnly := v1alpha1.PipelineRule{Name: "remediation-only",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
					Expression: "incident.impact.exists(i, 'NvLinkDown' in i.reasons)"}}},
				Remediation: &v1alpha1.RemediationSection{Enabled: false}}
			createPolicy(ctx, false, reasonRule("xid", "GpuXidError"), remediationOnly)
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("kept")
			createNode(ctx, name)
			cleanupIncident(name)

			// The failure of the GPU is a failure of another type: no rule can select it.
			service := NewIncidentService(env.Client, env.Client, false, safeguards)
			Expect(report(ctx, service, failure(name, "GpuXidError"), failure(name, "NvLinkDown"),
				deviceFailure(name, "gpu-0", "UnknownCheck"))).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError", "NvLinkDown"))
		})

	// A rule that fails to evaluate for an open incident is an error, not a match. The write of the node fails with
	// FailedPrecondition, and the reply names the rule and the error of the evaluation. The nodes before it in the
	// batch keep their writes, as for each failed write. The report path still creates the IncidentReport of each
	// incident. The client sends the batch again, and the error repeats until the policy or the incident changes.
	It("fail the write of a node with FailedPrecondition when a rule cannot be evaluated for its open incident",
		func(ctx SpecContext) {
			// CEL gives false for false && error, so the rule fails only for the failures of NvLinkDown.
			broken := expressionRule("broken", "incident.impact.exists(i, 'NvLinkDown' in i.reasons) && "+
				"incident.impact[3].selector.kind == 'GPU'")
			policy := createPolicy(ctx, false, reasonRule("xid", "GpuXidError"), broken)
			safeguards, _ := startSafeguards(ctx)

			first, second := "a-"+uniqueName("rule-error"), "b-"+uniqueName("rule-error")
			for _, name := range []string{first, second} {
				createNode(ctx, name)
				cleanupIncident(name)
			}

			ruleErrors := incidentWrites.WithLabelValues(writeRuleError)
			before := counterOf(ruleErrors)
			xid, nvlink := failure(first, "GpuXidError"), failure(second, "NvLinkDown")
			service := NewIncidentService(env.Client, env.Client, true, safeguards)

			for range 2 {
				err := report(ctx, service, xid, nvlink)
				Expect(status.Code(err)).To(Equal(codes.FailedPrecondition), "error: %v", err)
				Expect(status.Convert(err).Message()).To(And(ContainSubstring("failed to write the Incident of node "+
					second), ContainSubstring("a rule of the PipelinePolicies failed to evaluate"),
					ContainSubstring(v1alpha1.RuleSetName(policy.Name, "broken"))))
			}

			Expect(incidentReasonsOf(getIncident(ctx, first))).To(ConsistOf("GpuXidError"),
				"the write of the node before it stands")
			expectNoIncident(ctx, second)
			Expect(counterOf(ruleErrors)).To(Equal(before + 2))
			expectReport(ctx, xid)
			expectReport(ctx, nvlink)
		})

	// The service reads no Node: a Node condition counts as a match, so a rule that a Node could select keeps its
	// incidents. Its Incident conditions still decide. The Node is not data of the service, so this is a design
	// choice, not an error.
	It("count a Node condition of a rule as a match, and keep only the incidents that its Incident conditions match",
		func(ctx SpecContext) {
			training := v1alpha1.PipelineRule{Name: "training",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{
					{Kind: v1alpha1.RuleKindIncident, Expression: "incident.type == 'DeviceFailed'"},
					{Kind: v1alpha1.RuleKindNode,
						Expression: "node.metadata.labels['example.com/pool'] == 'training'"}}},
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}
			createPolicy(ctx, false, training)
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("node-rule")
			createNode(ctx, name)
			cleanupIncident(name)

			service := NewIncidentService(env.Client, env.Client, false, safeguards)
			Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())
			expectNoIncident(ctx, name)

			Expect(report(ctx, service, deviceFailure(name, "gpu-0", "GpuDoubleBitEccError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuDoubleBitEccError"))
		})

	// A dropped end of a failure would keep the node in quarantine.
	It("never drop a RESOLVED incident", func(ctx SpecContext) {
		createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
		safeguards, _ := startSafeguards(ctx)

		name := uniqueName("resolved")
		createNode(ctx, name)
		cleanupIncident(name)

		// The failure came before the policy changed: a service with no safeguards writes it.
		Expect(report(ctx, newService(false), failure(name, "UnknownCheck"))).To(Succeed())

		before := droppedOf(dropNoRule)
		Expect(report(ctx, NewIncidentService(env.Client, env.Client, false, safeguards),
			recovery(name, "UnknownCheck"))).To(Succeed())

		Expect(getIncident(ctx, name).Spec.Incidents).To(HaveEach(HaveField("Status", metav1.ConditionFalse)))
		Expect(droppedOf(dropNoRule)).To(Equal(before))
	})

	It("drop an incident while the breaker of its policy is TRIPPED, and keep it after a reset of the breaker",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, true, reasonRule("xid", "GpuXidError"))
			safeguards, namespace := startSafeguards(ctx)

			name := uniqueName("tripped")
			createNode(ctx, name)
			cleanupIncident(name)

			service := NewIncidentService(env.Client, env.Client, false, safeguards)
			setBreakerState(ctx, safeguards, namespace, policy, breaker.StateTripped)

			before := droppedOf(dropBreakerTripped)
			Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
			expectNoIncident(ctx, name)
			Expect(droppedOf(dropBreakerTripped)).To(Equal(before + 1))

			setBreakerState(ctx, safeguards, namespace, policy, breaker.StateClosed)
			Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError"))
		})

	It("drop an incident of several matching policies only while the breakers of all of them are TRIPPED",
		func(ctx SpecContext) {
			first := createPolicy(ctx, true, reasonRule("xid", "GpuXidError"))
			second := createPolicy(ctx, true, reasonRule("xid", "GpuXidError"))
			safeguards, namespace := startSafeguards(ctx)

			name := uniqueName("two-policies")
			createNode(ctx, name)
			cleanupIncident(name)

			service := NewIncidentService(env.Client, env.Client, false, safeguards)
			setBreakerState(ctx, safeguards, namespace, first, breaker.StateTripped)
			setBreakerState(ctx, safeguards, namespace, second, breaker.StateTripped)

			Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
			expectNoIncident(ctx, name)

			setBreakerState(ctx, safeguards, namespace, second, breaker.StateClosed)
			Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError"))
		})

	// The interceptor of the secondary limits takes a token for the impact of each batch. A dropped incident changes no
	// state, so the settle gives its token back.
	It("take no token of the secondary limits for a dropped incident", func(ctx SpecContext) {
		createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
		safeguards, _ := startSafeguards(ctx)

		name := uniqueName("tokens")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(NewIncidentService(env.Client, env.Client, false, safeguards))

		for range 3 {
			Expect(send(ctx, failure(name, "UnknownCheck"))).To(Succeed())
		}

		Expect(send(ctx, failure(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, recovery(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, failure(name, "GpuXidError"))).To(beExhausted(name))
	})
})

// The write of a node decides after it reads the Incident of the node: a rule reads the failures that the incidents
// of the node give together, in the order of the batch.
var _ = Describe("The safeguards of the incident path, on the merged failures", func() {
	It("keep an incident that joins a failure that a rule selects, in the same batch and in a later batch",
		func(ctx SpecContext) {
			createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("join")
			createNode(ctx, name)
			cleanupIncident(name)

			before := droppedOf(dropNoRule)
			service := NewIncidentService(env.Client, env.Client, false, safeguards)

			// The incident that no rule selects comes first in the batch.
			Expect(report(ctx, service, failure(name, "UnknownCheck"), failure(name, "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, failure(name, "NvLinkDown"))).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("UnknownCheck", "GpuXidError",
				"NvLinkDown"))
			Expect(droppedOf(dropNoRule)).To(Equal(before))
		})

	// This is the limit of a rule that one incident makes match: the incidents of earlier batches are not merged.
	It("drop an incident that comes in a batch before the incident that makes its failure match",
		func(ctx SpecContext) {
			createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("earlier")
			createNode(ctx, name)
			cleanupIncident(name)

			before := droppedOf(dropNoRule)
			service := NewIncidentService(env.Client, env.Client, false, safeguards)

			Expect(report(ctx, service, failure(name, "UnknownCheck"))).To(Succeed())
			expectNoIncident(ctx, name)

			Expect(report(ctx, service, failure(name, "GpuXidError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError"))
			Expect(droppedOf(dropNoRule)).To(Equal(before + 1))
		})

	// A rule that counts the impacts needs the incidents of the GPUs together. Each incident of a failure of its type
	// stays, so that the count can match across batches.
	It("keep each incident of a failure type that a rule with a count of the impacts can select",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, false, expressionRule("two-gpus", twoGPUs))
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("count")
			createNode(ctx, name)
			cleanupIncident(name)

			before := droppedOf(dropNoRule)
			service := NewIncidentService(env.Client, env.Client, false, safeguards)

			Expect(report(ctx, service, deviceFailure(name, "gpu-0", "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, deviceFailure(name, "gpu-1", "GpuXidError"))).To(Succeed())

			// The rule cannot select a failure of the node: its type is not DeviceFailed.
			Expect(report(ctx, service, failure(name, "UnknownCheck"))).To(Succeed())

			incident := getIncident(ctx, name)
			gpus := failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)
			Expect(gpus).NotTo(BeNil())
			Expect(gpus.Impact).To(HaveLen(2))
			Expect(pipelinepolicy.MatchingPolicies(safeguards.policies, gpus)).To(ConsistOf(policy.Name))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(BeNil())
			Expect(droppedOf(dropNoRule)).To(Equal(before + 1))
		})

	It("drop an incident that only a rule with a count of the impacts can select, while the breaker of its policy is "+
		"TRIPPED", func(ctx SpecContext) {
		policy := createPolicy(ctx, true, expressionRule("two-gpus", twoGPUs))
		safeguards, namespace := startSafeguards(ctx)

		name := uniqueName("count-tripped")
		createNode(ctx, name)
		cleanupIncident(name)

		setBreakerState(ctx, safeguards, namespace, policy, breaker.StateTripped)

		before := droppedOf(dropBreakerTripped)
		Expect(report(ctx, NewIncidentService(env.Client, env.Client, false, safeguards),
			deviceFailure(name, "gpu-0", "GpuXidError"))).To(Succeed())
		expectNoIncident(ctx, name)
		Expect(droppedOf(dropBreakerTripped)).To(Equal(before + 1))
	})

	// A change of the severity moves the reason to the failure of the new type. The failure that the reason leaves
	// changes too, so a rule that selects that failure keeps the incident.
	It("keep an incident whose reason moves from a failure that a rule selects", func(ctx SpecContext) {
		createPolicy(ctx, false, expressionRule("degraded", "incident.type == 'DeviceDegraded'"))
		safeguards, _ := startSafeguards(ctx)

		name := uniqueName("moved")
		createNode(ctx, name)
		cleanupIncident(name)

		service := NewIncidentService(env.Client, env.Client, false, safeguards)
		Expect(report(ctx, service, deviceWarning(name, "gpu-0", "GpuEccError"))).To(Succeed())
		Expect(report(ctx, service, deviceFailure(name, "gpu-0", "GpuEccError"))).To(Succeed())

		incident := getIncident(ctx, name)
		Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceDegraded)).
			To(HaveField("Status", metav1.ConditionFalse))
		Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Status", metav1.ConditionTrue))
	})
})

// info returns failure as an information: the status INFO.
func info(node, reason string) *incidentv1.Incident {
	incident := failure(node, reason)
	incident.Status = incidentv1.IncidentStatus_INFO

	return incident
}

// dryRun returns the incident with the dry-run flag.
func dryRun(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.DryRun = true

	return incident
}

// The service does not process an INFO incident or an incident with the dry-run flag, whatever the policies. Each such
// incident still gets its report. The policy "all" selects each other incident.
var _ = Describe("The safeguards of the incident path, for the incidents that the service does not process", func() {
	It("drop an INFO incident and a dry-run incident before the rules: no Incident, a report each, and a success",
		func(ctx SpecContext) {
			createPolicy(ctx, false, expressionRule("all", "true"))
			safeguards, _ := startSafeguards(ctx)

			name := uniqueName("not-processed")
			createNode(ctx, name)
			cleanupIncident(name)

			information, test := info(name, "GpuTemperatureHigh"), dryRun(failure(name, "DeviceFellOffBus"))
			infos, dryRuns := droppedOf(dropInfo), droppedOf(dropDryRun)
			Expect(report(ctx, NewIncidentService(env.Client, env.Client, true, safeguards), information, test)).
				To(Succeed())

			expectNoIncident(ctx, name)
			Expect(expectReport(ctx, information).Spec.Status).To(Equal(v1alpha1.ReportStatusInfo))
			Expect(expectReport(ctx, test).Spec.DryRun).To(BeTrue())
			Expect(droppedOf(dropInfo)).To(Equal(infos + 1))
			Expect(droppedOf(dropDryRun)).To(Equal(dryRuns + 1))
		})

	// The end of a failure with the dry-run flag is a dry run too: the failure stays open.
	It("drop a RESOLVED incident with the dry-run flag", func(ctx SpecContext) {
		createPolicy(ctx, false, expressionRule("all", "true"))
		safeguards, _ := startSafeguards(ctx)

		name := uniqueName("dry-run-end")
		createNode(ctx, name)
		cleanupIncident(name)

		service := NewIncidentService(env.Client, env.Client, true, safeguards)
		Expect(report(ctx, service, failure(name, "DeviceFellOffBus"))).To(Succeed())

		end := dryRun(recovery(name, "DeviceFellOffBus"))
		dryRuns := droppedOf(dropDryRun)
		Expect(report(ctx, service, end)).To(Succeed())

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
		Expect(expectReport(ctx, end).Spec.Status).To(Equal(v1alpha1.ReportStatusResolved))
		Expect(droppedOf(dropDryRun)).To(Equal(dryRuns + 1))
	})

	// Merged into the failure of the node, the reason GpuXidError would make the rule select the other incident.
	It("leave the INFO and the dry-run incidents out of the merged failures", func(ctx SpecContext) {
		createPolicy(ctx, false, reasonRule("xid", "GpuXidError"))
		safeguards, _ := startSafeguards(ctx)

		name := uniqueName("not-merged")
		createNode(ctx, name)
		cleanupIncident(name)

		service := NewIncidentService(env.Client, env.Client, false, safeguards)
		Expect(report(ctx, service, info(name, "GpuXidError"), failure(name, "UnknownCheck"))).To(Succeed())
		Expect(report(ctx, service, dryRun(failure(name, "GpuXidError")), failure(name, "UnknownCheck"))).
			To(Succeed())

		expectNoIncident(ctx, name)
	})

	// These drops need no policy.
	It("drop them also with no safeguards", func(ctx SpecContext) {
		name := uniqueName("no-safeguards")
		createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), info(name, "GpuTemperatureHigh"),
			dryRun(failure(name, "DeviceFellOffBus")))).To(Succeed())

		expectNoIncident(ctx, name)
	})
})

// The two paths of Report: the reply is the result of the incident path. The report path is made slow with an
// interceptor of the client of the service.
var _ = Describe("The two paths of a report", func() {
	// slowReports returns a client of the suite whose creates of an IncidentReport wait for delay, or until their
	// context ends.
	slowReports := func(delay time.Duration) client.Client {
		return interceptor.NewClient(env.Client, interceptor.Funcs{Create: func(ctx context.Context,
			c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*v1alpha1.IncidentReport); ok {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
				}
			}

			return c.Create(ctx, obj, opts...)
		}})
	}

	It("reply after the write of an Incident with no wait for the reports, and stop the reports that run",
		func(ctx SpecContext) {
			name := uniqueName("cancel")
			createNode(ctx, name)
			cleanupIncident(name)

			stopped := lostReportsOf(lostCancelled)
			incident := failure(name, "DeviceFellOffBus")
			service := NewIncidentService(slowReports(time.Hour), env.Client, true, nil)

			start := time.Now()
			Expect(report(ctx, service, incident)).To(Succeed())
			Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
			Eventually(func() float64 { return lostReportsOf(lostCancelled) }).Should(Equal(stopped + 1))
			expectNoReport(ctx, incident)
		})

	It("wait for the reports when the incident path writes no Incident", func(ctx SpecContext) {
		name := uniqueName("wait")
		createNode(ctx, name)
		cleanupIncident(name)

		incident := failure(name, "DeviceFellOffBus")
		Expect(report(ctx, newService(false), incident)).To(Succeed())

		// The resend changes no Incident.
		delay := time.Second
		start := time.Now()
		Expect(report(ctx, NewIncidentService(slowReports(delay), env.Client, true, nil), incident)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically(">=", delay))
		expectReport(ctx, incident)
	})
})

// incidentReasonsOf returns the reasons of the open failures of the Incident.
func incidentReasonsOf(incident *v1alpha1.Incident) []string {
	var reasons []string

	for _, entry := range incident.Spec.Incidents {
		if entry.Status != metav1.ConditionTrue {
			continue
		}

		for _, impact := range entry.Impact {
			reasons = append(reasons, impact.Reasons...)
		}
	}

	return reasons
}
