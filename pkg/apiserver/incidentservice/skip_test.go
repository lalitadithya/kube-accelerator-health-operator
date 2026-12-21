package incidentservice

import (
	"context"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// reasonRule returns a rule of the quarantine stage that one incident with the reason makes match.
func reasonRule(name, reason string) v1alpha1.PipelineRule {
	return expressionRule(name, "incident.impact.exists(i, i.reason == '"+reason+"')")
}

// twoGPUs is a rule expression that matches a failure of two or more GPUs: it needs two incidents.
const twoGPUs = "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"

// createPolicy creates a PipelinePolicy with the rules.
func createPolicy(ctx context.Context, rules ...v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	GinkgoHelper()

	policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec: v1alpha1.PipelinePolicySpec{Rules: rules}}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	return policy
}

// loadPolicies reads the PipelinePolicies, for a service that skips the incidents that no rule selects.
func loadPolicies(ctx context.Context) *pipelinepolicy.Policies {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return policies
}

// The lines of the logs of a skip, of a drop and of a stop of the history.
const (
	// dropLine starts the log of the drop of the impacts that the call provides for a failure that no rule selects.
	dropLine = "Dropped the impacts of the call"
	// infoLine starts the log of an INFO incident that the service skips.
	infoLine = "Skipped an INFO incident"
	// dryRunLine starts the log of a dry run that the service skips.
	dryRunLine = "Skipped a dry-run incident"
	// stopLine starts the log of the reports that the end of the call stopped.
	stopLine = "The end of the call stopped the IncidentReports"
)

// recordLogs returns ctx with a logger that keeps its lines, and a function that counts the lines with a text.
func recordLogs(ctx context.Context) (context.Context, func(text string) int) {
	recorder := &logRecorder{}

	return klog.NewContext(ctx, recorder.logger()), func(text string) int {
		return len(slices.DeleteFunc(recorder.Lines(), func(line string) bool { return !strings.Contains(line, text) }))
	}
}

// expectNoIncident checks that the API server has no Incident named name.
func expectNoIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{}))).
		To(BeTrue())
}

// deviceImpact returns the impact of the GPU with the ID: the scope DEVICE, and the component kind gpu.
func deviceImpact(id string) *incidentv1.Impact {
	return &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
		Identifier: &incidentv1.Impact_Id{Id: id}}
}

// deviceFailure is a critical failure of the GPUs, with the reason, as a health check reports it.
func deviceFailure(reason string, gpus ...string) *incidentv1.Incident {
	incident := &incidentv1.Incident{
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
		},
	}

	for _, gpu := range gpus {
		incident.Impact = append(incident.Impact, deviceImpact(gpu))
	}

	return incident
}

// warning returns the incident with the status WARNING: a degradation, such as a failure of the type DeviceDegraded.
func warning(incident *incidentv1.Incident) *incidentv1.Incident {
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

var _ = Describe("The skips of the incident path", func() {
	It("drop an incident that no rule of any stage can select: no Incident, a report, and a success",
		func(ctx SpecContext) {
			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			policies := loadPolicies(ctx)

			name := uniqueName("no-rule")
			createNode(ctx, name)
			cleanupIncident(name)

			logged, lines := recordLogs(ctx)
			dropped := failure(name, "UnknownCheck")
			Expect(report(logged, serviceOf(env.Client, env.Client, true, policies), name, dropped)).
				To(Succeed())

			expectNoIncident(ctx, name)
			expectReport(ctx, name, dropped)
			Expect(lines(dropLine)).To(Equal(1))
		})

	It("keep an incident that a rule of any stage selects, also a rule with only a section of another stage",
		func(ctx SpecContext) {
			remediationOnly := v1alpha1.PipelineRule{Name: "remediation-only",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
					Expression: "incident.impact.exists(i, i.reason == 'NvLinkDown')"}}},
				Remediation: &v1alpha1.RemediationSection{Enabled: false}}
			createPolicy(ctx, reasonRule("xid", "GpuXidError"), remediationOnly)
			policies := loadPolicies(ctx)

			name := uniqueName("kept")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(ctx, service, name, failure(name, "GpuXidError"), failure(name, "NvLinkDown"),
				deviceFailure("UnknownCheck", "gpu-0"))).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError", "NvLinkDown"))
		})

	It("keep the impacts of a failure whose rule fails to evaluate, and log the error of the rule",
		func(ctx SpecContext) {
			broken := expressionRule("broken", "incident.impact.exists(i, i.reason == 'NvLinkDown') && "+
				"incident.impact[3].entity.kind == 'gpu'")
			policy := createPolicy(ctx, reasonRule("xid", "GpuXidError"), broken)
			policies := loadPolicies(ctx)

			name := uniqueName("rule-error")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(ctx, service, name, failure(name, "GpuXidError"))).To(Succeed())

			logged, lines := recordLogs(ctx)
			Expect(report(logged, service, name, recovery(name, "GpuXidError"), failure(name, "NvLinkDown"))).
				To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("NvLinkDown"))
			Expect(lines("A rule of the PipelinePolicies failed to evaluate")).To(Equal(1))
			Expect(lines(v1alpha1.RuleSetName(policy.Name, "broken"))).To(Equal(1))
			Expect(lines(dropLine)).To(BeZero())
		})

	It("stop the start of the service when a rule fails to evaluate for a failure type, with the type in the error",
		func(ctx SpecContext) {
			createPolicy(ctx, expressionRule("broken", "incident.missing == 'x'"))

			_, err := NewIncidentService(env.Client, env.Client, false, loadPolicies(ctx))
			Expect(err).To(MatchError(ContainSubstring("a rule of the PipelinePolicies failed to evaluate for the " +
				"failure type DeviceFailed")))
		})

	It("count a Node condition of a rule as a match, and keep only the incidents that its Incident conditions match",
		func(ctx SpecContext) {
			training := v1alpha1.PipelineRule{Name: "training",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{
					{Kind: v1alpha1.RuleKindIncident, Expression: "incident.type == 'DeviceFailed'"},
					{Kind: v1alpha1.RuleKindNode,
						Expression: "node.metadata.labels['example.com/pool'] == 'training'"}}},
				Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}
			createPolicy(ctx, training)
			policies := loadPolicies(ctx)

			name := uniqueName("node-rule")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			expectNoIncident(ctx, name)

			Expect(report(ctx, service, name, deviceFailure("GpuDoubleBitEccError", "gpu-0"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuDoubleBitEccError"))
		})

	It("never drop a RESOLVED incident", func(ctx SpecContext) {
		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		policies := loadPolicies(ctx)

		name := uniqueName("resolved")
		createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), name, failure(name, "UnknownCheck"))).To(Succeed())

		logged, lines := recordLogs(ctx)
		Expect(report(logged, serviceOf(env.Client, env.Client, false, policies), name,
			recovery(name, "UnknownCheck"))).To(Succeed())

		Expect(v1alpha1.IncidentResolved(&getIncident(ctx, name).Spec)).To(BeTrue())
		Expect(lines(dropLine)).To(BeZero())
	})

	It("keep the impact of a node entry open for a RESOLVED incident when they drop an open incident of its reason "+
		"in the same call", func(ctx SpecContext) {
		createPolicy(ctx, expressionRule("gone", "incident.type == 'NodeFailed' && "+
			"incident.impact.exists(i, i.reason == 'GpuFellOffBus')"))
		policies := loadPolicies(ctx)

		name := uniqueName("dropped-open")
		createNode(ctx, name)
		cleanupIncident(name)

		service := serviceOf(env.Client, env.Client, false, policies)
		Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())

		logged, lines := recordLogs(ctx)
		Expect(report(logged, service, name, resolved(gpuRebootFailure("GPU-0")),
			deviceFailure("GpuFellOffBus", "GPU-1"))).To(Succeed())

		Expect(lines(dropLine)).To(Equal(1))
		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
			HaveExactElements(beImpact("", "GpuFellOffBus", false, "REBOOT"))))
	})
	It("take no token of the secondary limits for a dropped incident", func(ctx SpecContext) {
		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		policies := loadPolicies(ctx)

		name := uniqueName("tokens")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(serviceOf(env.Client, env.Client, false, policies))

		for range 3 {
			Expect(send(ctx, name, failure(name, "UnknownCheck"))).To(Succeed())
		}

		Expect(send(ctx, name, failure(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, name, recovery(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, name, failure(name, "GpuXidError"))).To(beExhausted(name))
	})
})

// The rules read the failure of each entry after the merge of the call into the live Incident.
var _ = Describe("The drops of the incident path, on the merged failures", func() {
	It("keep an incident that joins a failure that a rule selects, in the same call and in a later call",
		func(ctx SpecContext) {
			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			policies := loadPolicies(ctx)

			name := uniqueName("join")
			createNode(ctx, name)
			cleanupIncident(name)

			logged, lines := recordLogs(ctx)
			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(logged, service, name, failure(name, "UnknownCheck"), failure(name, "GpuXidError"))).
				To(Succeed())
			Expect(report(logged, service, name, failure(name, "NvLinkDown"))).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("UnknownCheck", "GpuXidError", "NvLinkDown"))
			Expect(lines(dropLine)).To(BeZero())
		})

	It("drop the impacts that a call provides for a failure that no rule selects after the merge, and keep the live "+
		"impacts and the resolves", func(ctx SpecContext) {
		name := uniqueName("drop-provided")
		createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), name, warning(failure(name, "UnknownCheck")))).To(Succeed())

		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		service := serviceOf(env.Client, env.Client, false, loadPolicies(ctx))

		logged, lines := recordLogs(ctx)
		Expect(report(logged, service, name, recovery(name, "UnknownCheck"), warning(failure(name, "NvLinkDown")))).
			To(Succeed())

		Expect(lines(dropLine)).To(Equal(1))
		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeDegraded)).To(HaveField("Impact",
			HaveExactElements(beImpact("", "UnknownCheck", true, "REBOOT"))))
	})

	It("drop an incident that comes in a call before the incident that makes its failure match",
		func(ctx SpecContext) {
			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			policies := loadPolicies(ctx)

			name := uniqueName("earlier")
			createNode(ctx, name)
			cleanupIncident(name)

			logged, lines := recordLogs(ctx)
			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(logged, service, name, failure(name, "UnknownCheck"))).To(Succeed())
			expectNoIncident(ctx, name)

			Expect(report(logged, service, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError"))
			Expect(lines(dropLine)).To(Equal(1))
		})

	It("keep each incident of a failure type that a rule with a count of the impacts can select",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, expressionRule("two-gpus", twoGPUs))
			policies := loadPolicies(ctx)

			name := uniqueName("count")
			createNode(ctx, name)
			cleanupIncident(name)

			logged, lines := recordLogs(ctx)
			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(logged, service, name, deviceFailure("GpuXidError", "gpu-0"))).To(Succeed())
			Expect(report(logged, service, name, deviceFailure("GpuXidError", "gpu-1"))).To(Succeed())

			Expect(report(logged, service, name, failure(name, "UnknownCheck"))).To(Succeed())

			incident := getIncident(ctx, name)
			gpus := failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)
			Expect(gpus).NotTo(BeNil())
			Expect(gpus.Impact).To(HaveLen(2))
			Expect(pipelinepolicy.MatchingPolicies(policies, gpus)).To(ConsistOf(policy.Name))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", BeEmpty()))
			Expect(lines(dropLine)).To(Equal(1))
		})

	It("drop an open incident of a type that no rule selects, also when an impact of another type has its fault",
		func(ctx SpecContext) {
			createPolicy(ctx, expressionRule("degraded", "incident.type == 'DeviceDegraded'"))
			policies := loadPolicies(ctx)

			name := uniqueName("moved")
			createNode(ctx, name)
			cleanupIncident(name)

			logged, lines := recordLogs(ctx)
			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(logged, service, name, warning(deviceFailure("GpuEccError", "gpu-0")))).To(Succeed())
			Expect(report(logged, service, name, deviceFailure("GpuEccError", "gpu-0"))).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact",
				HaveExactElements(And(HaveField("Reason", reporter+"/GpuEccError"), HaveField("Resolved", false)))))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
			Expect(lines(dropLine)).To(Equal(1))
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

// The policy "all" of the specs selects each incident that the service processes.
var _ = Describe("The skips of the incident path, for the incidents that the service does not process", func() {
	It("drop an INFO incident and a dry-run incident before the rules: no Incident, a report each, and a success",
		func(ctx SpecContext) {
			createPolicy(ctx, expressionRule("all", "true"))
			policies := loadPolicies(ctx)

			name := uniqueName("not-processed")
			createNode(ctx, name)
			cleanupIncident(name)

			information, test := info(name, "GpuTemperatureHigh"), dryRun(failure(name, "DeviceFellOffBus"))
			logged, lines := recordLogs(ctx)
			Expect(report(logged, serviceOf(env.Client, env.Client, true, policies), name, information,
				test)).To(Succeed())

			expectNoIncident(ctx, name)
			Expect(expectReport(ctx, name, information).Spec.Status).To(Equal(v1alpha1.ReportStatusInfo))
			Expect(expectReport(ctx, name, test).Spec.DryRun).To(BeTrue())
			Expect(lines(infoLine)).To(Equal(1))
			Expect(lines(dryRunLine)).To(Equal(1))
		})

	It("drop a RESOLVED incident with the dry-run flag", func(ctx SpecContext) {
		createPolicy(ctx, expressionRule("all", "true"))
		policies := loadPolicies(ctx)

		name := uniqueName("dry-run-end")
		createNode(ctx, name)
		cleanupIncident(name)

		service := serviceOf(env.Client, env.Client, true, policies)
		Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		end := dryRun(recovery(name, "DeviceFellOffBus"))
		logged, lines := recordLogs(ctx)
		Expect(report(logged, service, name, end)).To(Succeed())

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
		Expect(expectReport(ctx, name, end).Spec.Status).To(Equal(v1alpha1.ReportStatusResolved))
		Expect(lines(dryRunLine)).To(Equal(1))
	})

	It("leave the INFO and the dry-run incidents out of the merged failures", func(ctx SpecContext) {
		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		policies := loadPolicies(ctx)

		name := uniqueName("not-merged")
		createNode(ctx, name)
		cleanupIncident(name)

		service := serviceOf(env.Client, env.Client, false, policies)
		Expect(report(ctx, service, name, info(name, "GpuXidError"), failure(name, "UnknownCheck"))).To(Succeed())
		Expect(report(ctx, service, name, dryRun(failure(name, "GpuXidError")), failure(name, "UnknownCheck"))).
			To(Succeed())

		expectNoIncident(ctx, name)
	})

	It("drop them also with no policies", func(ctx SpecContext) {
		name := uniqueName("no-policies")
		createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), name, info(name, "GpuTemperatureHigh"),
			dryRun(failure(name, "DeviceFellOffBus")))).To(Succeed())

		expectNoIncident(ctx, name)
	})
})

// The specs make the report path slow with an interceptor of the client of the service.
var _ = Describe("The history of a call, before the reply", func() {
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

	It("wait for the reports before the reply, also after the write of an Incident", func(ctx SpecContext) {
		name := uniqueName("wait")
		createNode(ctx, name)
		cleanupIncident(name)

		incident := failure(name, "DeviceFellOffBus")
		delay := time.Second
		start := time.Now()
		Expect(report(ctx, serviceOf(slowReports(delay), env.Client, true, nil), name, incident)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically(">=", delay))

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
		expectReport(ctx, name, incident)
	})

	It("stop the reports when the client cancels the call, and count them as lost with one log line",
		func(ctx SpecContext) {
			name := uniqueName("cancel")
			createNode(ctx, name)
			cleanupIncident(name)
			Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			stopped := lostReportsOf(lostCancelled)
			incidents := []*incidentv1.Incident{failure(name, "DeviceFellOffBus"), failure(name, "GpuXidError")}

			call, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()

			logged, lines := recordLogs(call)
			Expect(report(logged, serviceOf(slowReports(time.Hour), env.Client, true, nil), name, incidents...)).
				To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus", "GpuXidError"))
			Expect(lostReportsOf(lostCancelled)).To(Equal(stopped + 2))
			Expect(lines(stopLine)).To(Equal(1))

			for _, incident := range incidents {
				expectNoReport(ctx, name, incident)
			}
		})
})

// incidentReasonsOf returns the reasons of the open impacts of the Incident, with no agent.
func incidentReasonsOf(incident *v1alpha1.Incident) []string {
	var reasons []string

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if _, reason, ok := v1alpha1.SplitReason(impact.Reason); ok && !impact.Resolved {
				reasons = append(reasons, reason)
			}
		}
	}

	return reasons
}
