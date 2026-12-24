package service

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// reasonRule returns a rule of the quarantine stage that one incident with the reason makes match.
func reasonRule(name, reason string) incidentv1alpha1.PipelineRule {
	return expressionRule(name, "incident.impact.exists(i, i.reason == '"+reason+"')")
}

// twoGPUs is a rule expression that matches an entry of two or more GPUs: it needs two incidents.
const twoGPUs = "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"

// createPolicy creates a PipelinePolicy with the rules.
func createPolicy(ctx context.Context, rules ...incidentv1alpha1.PipelineRule) *incidentv1alpha1.PipelinePolicy {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec:       incidentv1alpha1.PipelinePolicySpec{Rules: rules},
	}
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

// expectNoIncident checks that the API server has no Incident named name.
func expectNoIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &incidentv1alpha1.Incident{}))).
		To(BeTrue())
}

// deviceImpact returns the impact of the GPU with the ID: the scope DEVICE, and the component kind gpu.
func deviceImpact(id string) *incidentv1.Impact {
	return &incidentv1.Impact{
		Scope:         incidentv1.ScopeType_DEVICE,
		ComponentKind: "gpu",
		Identifier:    &incidentv1.Impact_Id{Id: id},
	}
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

// warning returns the incident with the status WARNING: a degradation, such as an entry of the type DeviceDegraded.
func warning(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.Status = incidentv1.IncidentStatus_WARNING

	return incident
}

// expressionRule returns a rule of the quarantine stage that matches the entries for which the expression is true.
func expressionRule(name, expression string) incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name: name,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{
				{Kind: incidentv1alpha1.RuleKindIncident, Expression: expression},
			},
		},
		Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
	}
}

// entryOfType returns the entry of the type of the Incident, or nil.
func entryOfType(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
) *incidentv1alpha1.IncidentEntry {
	for i := range incident.Spec.Incidents {
		if incident.Spec.Incidents[i].Type == entryType {
			return &incident.Spec.Incidents[i]
		}
	}

	return nil
}

var _ = Describe("The skips of the incident path", func() {
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_OnlyTheInputTheRulesRead_IsRequired
	It("keep an incident that a rule of any stage selects, also a rule with only a section of another stage",
		func(ctx SpecContext) {
			remediationOnly := incidentv1alpha1.PipelineRule{
				Name: "remediation-only",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{
						{
							Kind:       incidentv1alpha1.RuleKindIncident,
							Expression: "incident.impact.exists(i, i.reason == 'NvLinkDown')",
						},
					},
				},
				Remediation: &incidentv1alpha1.RemediationSection{Enabled: false},
			}
			createPolicy(ctx, reasonRule("xid", "GpuXidError"), remediationOnly)
			policies := loadPolicies(ctx)

			name := uniqueName("kept")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(
				ctx,
				service,
				name,
				failure(name, "GpuXidError"),
				failure(name, "NvLinkDown"),
				deviceFailure("UnknownCheck", "gpu-0"),
			)).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError", "NvLinkDown"))
		})

	It("keep the impacts of an entry whose rule fails to evaluate", func(ctx SpecContext) {
		brokenExpression := "incident.impact.exists(i, i.reason == 'NvLinkDown') && incident.impact[3].entity.kind == 'gpu'"
		createPolicy(ctx, reasonRule("xid", "GpuXidError"), expressionRule("broken", brokenExpression))
		policies := loadPolicies(ctx)

		name := uniqueName("rule-error")
		createNode(ctx, name)
		cleanupIncident(name)

		service := serviceOf(env.Client, env.Client, false, policies)
		Expect(report(ctx, service, name, failure(name, "GpuXidError"))).To(Succeed())

		Expect(report(ctx, service, name, recovery(name, "GpuXidError"), failure(name, "NvLinkDown"))).To(Succeed())

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("NvLinkDown"))
	})

	It("stop the start of the service when a rule fails to evaluate for an entry type, with the type in the error",
		func(ctx SpecContext) {
			createPolicy(ctx, expressionRule("broken", "incident.missing == 'x'"))

			_, err := NewIncidentService(ctx, env.Client, env.Client, false, loadPolicies(ctx))
			Expect(err).To(MatchError(ContainSubstring(
				"failed to evaluate the PipelinePolicies for the entry type DeviceFailed",
			)))
		})

	It("count a Node condition of a rule as a match, and keep only the incidents that its Incident conditions match",
		func(ctx SpecContext) {
			training := incidentv1alpha1.PipelineRule{
				Name: "training",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{
						{
							Kind:       incidentv1alpha1.RuleKindIncident,
							Expression: "incident.type == 'DeviceFailed'",
						},
						{
							Kind:       incidentv1alpha1.RuleKindNode,
							Expression: "node.metadata.labels['example.com/pool'] == 'training'",
						},
					},
				},
				Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
			}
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

	It("keep the impact of a node entry open for a RESOLVED incident when they drop an open incident of its reason "+
		"in the same call",
		func(ctx SpecContext) {
			goneExpression := "incident.type == 'NodeFailed' && incident.impact.exists(i, i.reason == 'GpuFellOffBus')"
			createPolicy(ctx, expressionRule("gone", goneExpression))
			policies := loadPolicies(ctx)

			name := uniqueName("dropped-open")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())

			Expect(report(ctx, service, name, resolved(gpuRebootFailure("GPU-0")), deviceFailure("GpuFellOffBus", "GPU-1"))).
				To(Succeed())

			incident := getIncident(ctx, name)
			openImpact := HaveExactElements(beImpact("", "GpuFellOffBus", false, "REBOOT"))

			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", openImpact))
		})

	It("take no token of the secondary limits for a dropped incident", func(ctx SpecContext) {
		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		policies := loadPolicies(ctx)

		name := uniqueName("tokens")
		createNode(ctx, name)
		cleanupIncident(name)

		send := throughLimits(serviceOf(env.Client, env.Client, false, policies))

		for range 3 {
			Expect(send(ctx, agent, name, failure(name, "UnknownCheck"))).To(Succeed())
		}

		Expect(send(ctx, agent, name, failure(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, agent, name, recovery(name, "GpuXidError"))).To(Succeed())
		Expect(send(ctx, agent, name, failure(name, "GpuXidError"))).To(beExhausted(agent, name, "GpuXidError"))
	})
})

// The rules read each entry after the merge of the call into the live Incident.
var _ = Describe("The drops of the incident path, on the merged entries", func() {
	It("keep an incident that joins an entry that a rule selects, in the same call and in a later call",
		func(ctx SpecContext) {
			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			policies := loadPolicies(ctx)

			name := uniqueName("join")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(ctx, service, name, failure(name, "UnknownCheck"), failure(name, "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())

			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("UnknownCheck", "GpuXidError", "NvLinkDown"))
		})

	It("drop the impacts that a call provides for an entry that no rule selects after the merge, and keep the live "+
		"impacts and the resolves",
		func(ctx SpecContext) {
			name := uniqueName("drop-provided")
			createNode(ctx, name)
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, warning(failure(name, "UnknownCheck")))).To(Succeed())

			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			service := serviceOf(env.Client, env.Client, false, loadPolicies(ctx))

			Expect(report(ctx, service, name, recovery(name, "UnknownCheck"), warning(failure(name, "NvLinkDown")))).
				To(Succeed())

			resolvedImpact := HaveExactElements(beImpact("", "UnknownCheck", true, "REBOOT"))
			nodeDegraded := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeDegraded)
			Expect(nodeDegraded).To(HaveField("Impact", resolvedImpact))
		})

	It("drop an incident that comes in a call before the incident that makes its entry match",
		func(ctx SpecContext) {
			createPolicy(ctx, reasonRule("xid", "GpuXidError"))
			policies := loadPolicies(ctx)

			name := uniqueName("earlier")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(ctx, service, name, failure(name, "UnknownCheck"))).To(Succeed())
			expectNoIncident(ctx, name)

			Expect(report(ctx, service, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("GpuXidError"))
		})

	It("keep each incident of an entry type that a rule with a count of the impacts can select",
		func(ctx SpecContext) {
			policy := createPolicy(ctx, expressionRule("two-gpus", twoGPUs))
			policies := loadPolicies(ctx)

			name := uniqueName("count")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)

			Expect(report(ctx, service, name, deviceFailure("GpuXidError", "gpu-0"))).To(Succeed())
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", "gpu-1"))).To(Succeed())

			Expect(report(ctx, service, name, failure(name, "UnknownCheck"))).To(Succeed())

			incident := getIncident(ctx, name)
			gpus := entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)
			Expect(gpus).NotTo(BeNil())
			Expect(gpus.Impact).To(HaveLen(2))
			Expect(pipelinepolicy.MatchingPolicies(ctx, policies, gpus)).To(ConsistOf(policy.Name))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", BeEmpty()))
		})

	It("drop an open incident of a type that no rule selects, also when an impact of another type has its reason",
		func(ctx SpecContext) {
			createPolicy(ctx, expressionRule("degraded", "incident.type == 'DeviceDegraded'"))
			policies := loadPolicies(ctx)

			name := uniqueName("moved")
			createNode(ctx, name)
			cleanupIncident(name)

			service := serviceOf(env.Client, env.Client, false, policies)
			Expect(report(ctx, service, name, warning(deviceFailure("GpuEccError", "gpu-0")))).To(Succeed())
			Expect(report(ctx, service, name, deviceFailure("GpuEccError", "gpu-0"))).To(Succeed())

			incident := getIncident(ctx, name)
			openImpact := HaveExactElements(And(HaveField("Reason", "GpuEccError"), HaveField("Resolved", false)))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact", openImpact))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
		})
})

// info returns a failure of the node as an information: the status INFO.
func info(nodeName, reason string) *incidentv1.Incident {
	incident := failure(nodeName, reason)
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

			information := info(name, "GpuTemperatureHigh")
			test := dryRun(failure(name, "DeviceFellOffBus"))
			service := serviceOf(env.Client, env.Client, true, policies)
			Expect(report(ctx, service, name, information, test)).To(Succeed())

			expectNoIncident(ctx, name)
			Expect(expectReport(ctx, name, information).Spec.Status).To(Equal(incidentv1alpha1.ReportStatusInfo))
			Expect(expectReport(ctx, name, test).Spec.DryRun).To(BeTrue())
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
		Expect(report(ctx, service, name, end)).To(Succeed())

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
		Expect(expectReport(ctx, name, end).Spec.Status).To(Equal(incidentv1alpha1.ReportStatusResolved))
	})

	It("leave the INFO and the dry-run incidents out of the merged entries", func(ctx SpecContext) {
		createPolicy(ctx, reasonRule("xid", "GpuXidError"))
		policies := loadPolicies(ctx)

		name := uniqueName("not-merged")
		createNode(ctx, name)
		cleanupIncident(name)

		service := serviceOf(env.Client, env.Client, false, policies)
		Expect(report(ctx, service, name, info(name, "GpuXidError"), failure(name, "UnknownCheck"))).To(Succeed())
		Expect(report(ctx, service, name, dryRun(failure(name, "GpuXidError")), failure(name, "UnknownCheck"))).To(Succeed())

		expectNoIncident(ctx, name)
	})
})

// The specs make the report path slow with an interceptor of the client of the service.
var _ = Describe("The history of a call, before the reply", func() {
	slowReports := func(delay time.Duration) client.Client {
		return interceptor.NewClient(env.Client, interceptor.Funcs{
			Create: func(ctx context.Context, wrapped client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*incidentv1alpha1.IncidentReport); ok {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(delay):
					}
				}

				return wrapped.Create(ctx, obj, opts...)
			},
		})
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

	It("stop the reports when the client cancels the call", func(ctx SpecContext) {
		name := uniqueName("cancel")
		createNode(ctx, name)
		cleanupIncident(name)
		Expect(report(ctx, newService(false), name, failure(name, "DeviceFellOffBus"))).To(Succeed())

		incidents := []*incidentv1.Incident{failure(name, "DeviceFellOffBus"), failure(name, "GpuXidError")}

		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()

		slowService := serviceOf(slowReports(time.Hour), env.Client, true, nil)
		Expect(report(callCtx, slowService, name, incidents...)).To(Succeed())

		Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus", "GpuXidError"))

		for _, incident := range incidents {
			expectNoReport(ctx, name, incident)
		}
	})
})

// incidentReasonsOf returns the reasons of the open impacts of the Incident.
func incidentReasonsOf(incident *incidentv1alpha1.Incident) []string {
	var reasons []string

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if !impact.Resolved {
				reasons = append(reasons, impact.Reason)
			}
		}
	}

	return reasons
}
