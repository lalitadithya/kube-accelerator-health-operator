package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The preconditions of the remediation", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Skip event when node not drained
	It("start no work, and write nothing, while the drain of the generation is not done", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeFailure(name, reboot))
		recordStage(ctx, name, quarantineStage, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded)

		expectNoWrite(ctx, r, name)

		recordStage(ctx, name, drainStage, v1alpha1.ConditionDrained, v1alpha1.ReasonInProgress)
		expectNoWrite(ctx, r, name)
	})

	It("start no work for an Incident that is being deleted", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		markDeleted(ctx, name)

		expectNoWrite(ctx, r, name)
	})

	It("follow the stored plan with no new work while Remediated is InProgress and the drain did not catch up",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, r, name)
			planned := sectionOf(ctx, name)

			setEntries(ctx, name, nodeFailure(name, reboot), gpuFailure("GPU-1"))
			mustPass(ctx, r, name)

			Expect(requestsOf(ctx, name)).To(HaveLen(1), "no new plan, so no new request")
			Expect(sectionOf(ctx, name)).To(Equal(planned), "the stored plan and its generation stay")
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 1"), HaveField("ObservedGeneration", planned.ObservedGeneration)))
		})
})

var _ = Describe("The plan of the remediation", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Successful RESTART_BM action
	It("holds the impacted entities of the open failure, the parameters of its rule and the tests of the same rule",
		func(ctx SpecContext) {
			rule := withTests(remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed)), dcgmDiag)
			rule.Remediation.Parameters = map[string]string{"mode": "warm"}
			r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				resolved := gpuFailure("GPU-9")
				resolved.Type, resolved.Status = v1alpha1.IncidentTypeDeviceDegraded, metav1.ConditionFalse

				return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1"), resolved}
			})

			mustPass(ctx, r, name)

			Expect(sectionOf(ctx, name)).To(Equal(&v1alpha1.RemediationStatus{
				Plan: &v1alpha1.RemediationPlan{
					Entities: []v1alpha1.PlannedEntity{
						{Type: v1alpha1.IncidentTypeDeviceFailed, Index: 0, Selector: gpu("GPU-0")},
						{Type: v1alpha1.IncidentTypeDeviceFailed, Index: 1, Selector: gpu("GPU-1")},
					},
					Parameters: map[string]string{"mode": "warm"},
					Tests:      []string{dcgmDiag},
				},
				ObservedGeneration: getIncident(ctx, name).Generation,
			}))
		})

	DescribeTable("gives no test when the revalidation section of the rule is absent or off",
		func(ctx SpecContext, revalidation *v1alpha1.RevalidationSection) {
			rule := remediateRule("all", matchAll())
			rule.Revalidation = revalidation
			r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)

			mustPass(ctx, r, name)

			Expect(sectionOf(ctx, name).Plan.Tests).To(BeEmpty())
		},
		Entry("no revalidation section", nil),
		Entry("a revalidation section that is off", &v1alpha1.RevalidationSection{Enabled: false}),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/stop_test.go: TestEvaluateStop/stop rule matches
	DescribeTable("writes nothing, and creates no request, when no rule turns the remediation on",
		func(ctx SpecContext, rules ...v1alpha1.PipelineRule) {
			r := newRemediation(loadPolicies(ctx, rules...), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)

			expectNoWrite(ctx, r, name)
		},
		Entry("no rule matches the failure", remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed))),
		Entry("the rule turns the remediation off", v1alpha1.PipelineRule{Name: "off", Match: matchAll(),
			Remediation: &v1alpha1.RemediationSection{Enabled: false}}),
	)

	It("is not made when no failure is open", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		drain(ctx, name)

		expectNoWrite(ctx, r, name)
	})
})

var _ = Describe("Step 1 of the remediation: the RemediationRequest", func() {
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_NewCRCarriesEquivalenceGroupMarker
	It("is created for each impact with the name of the entity, its place and the action, and the Incident "+
		"controls it", func(ctx SpecContext) {
		rule := remediateRule("gpus", matchAll())
		rule.Remediation.Parameters = map[string]string{"timeout": "10m"}
		r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		})

		mustPass(ctx, r, name)

		incident := getIncident(ctx, name)
		for index, id := range []string{"GPU-0", "GPU-1"} {
			request := remediationRequest(ctx, RemediationRequestName(name, gpu(id), index, reset))
			Expect(request).NotTo(BeNil(), "the request of %s", id)
			Expect(request.Name).To(MatchRegexp(`^[0-9a-f]{8}-%d-component-reset$`, index))
			Expect(request.Spec).To(Equal(v1alpha1.RemediationRequestSpec{ImpactSelector: gpu(id),
				RecoveryAction: reset, Parameters: map[string]string{"timeout": "10m"}}))
			Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())
			Expect(request.OwnerReferences[0].BlockOwnerDeletion).To(Equal(ptr.To(false)))
		}

		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "), HaveField("ObservedGeneration", incident.Generation)))

		mustPass(ctx, r, name)
		Expect(requestsOf(ctx, name)).To(HaveLen(2), "a later pass creates no second request")
	})

	It("acts on the node for a step at the scope NODE, also for the impact of a device", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{openFailure(v1alpha1.IncidentTypeNodeFailed,
				impact(gpu("GPU-1"), v1alpha1.ScopeNode, reboot))}
		})

		mustPass(ctx, r, name)

		request := remediationRequest(ctx, RemediationRequestName(name, gpu("GPU-1"), 0, reboot))
		Expect(request).NotTo(BeNil())
		Expect(request.Spec.ImpactSelector).To(Equal(nodeSelector(name)))
	})

	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition false returns allow create - failed
	DescribeTable("fails the remediation when the request ends with no success",
		func(ctx SpecContext, succeeded metav1.ConditionStatus, accepted metav1.ConditionStatus, message string) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, r, name)

			request := RemediationRequestName(name, nodeSelector(name), 0, reboot)
			reportRequest(ctx, request, accepted, succeeded, "BMC error")
			mustPass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The RemediationRequest "+request+message))
		},
		Entry("the plugin refuses the request", metav1.ConditionStatus(""), metav1.ConditionFalse,
			" was refused: BMC error"),
		Entry("the action fails", metav1.ConditionFalse, metav1.ConditionTrue, " failed: BMC error"),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Unsupported action
	DescribeTable("fails an impact whose first step cannot run, and creates no request for it",
		func(ctx SpecContext, ladder []v1alpha1.RecoveryStep, message string) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				failure := gpuFailure("GPU-0")
				failure.Impact[0].RecoveryLadder = ladder

				return []v1alpha1.IncidentEntry{failure}
			})

			mustPass(ctx, r, name)

			Expect(requestsOf(ctx, name)).To(BeEmpty())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed, message))
		},
		Entry("no recovery ladder", nil, "GPU GPU-0 has no first recovery action"),
		Entry("a first step at the scope of a node group",
			[]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNodeGroup, Action: reboot}},
			"has the scope NODE_GROUP: only the scopes NODE and DEVICE are remediated yet"),
	)
})

var _ = Describe("Step 2 of the remediation: the cool-down", func() {
	It("waits for the failure to resolve, at most the cool-down after the success, and requeues at its end",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, r, name)

			remediationSucceeded(ctx, RemediationRequestName(name, nodeSelector(name), 0, reboot))
			result := mustPass(ctx, r, name)

			Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 2: waiting up to 1m0s for the failure of Node "+name+" to resolve"))
		})

	It("fails the remediation when the cool-down ends with the failure open, and runs no validation",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag))
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)

			request := RemediationRequestName(name, nodeSelector(name), 0, reboot)
			remediationSucceeded(ctx, request)
			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The failure of Node "+name+" stayed open for the cool-down of 1m0s after the RemediationRequest "+
					request))
			Expect(validationsOf(ctx, name)).To(BeEmpty())
		})
})

var _ = Describe("Step 3 of the remediation: the validation", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("tests the node after its failure resolves, with the tests of the plan, and the stored plan stays",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			resolvedAfterSuccess(ctx, r, name)
			planned := sectionOf(ctx, name)

			mustPass(ctx, r, name)

			validation := validationRequest(ctx, ValidationRequestName(name, nodeSelector(name), 0))
			Expect(validation).NotTo(BeNil())
			Expect(validation.Spec).To(And(
				HaveField("Targets", Equal([]v1alpha1.ValidationTarget{{Name: name}})),
				HaveField("Tests", Equal([]string{dcgmDiag})),
				HaveField("Trigger", v1alpha1.ValidationTriggerRevalidation)))
			Expect(metav1.IsControlledBy(validation, getIncident(ctx, name))).To(BeTrue())
			Expect(sectionOf(ctx, name)).To(Equal(planned))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 3: waiting for the ValidationRequest "+validation.Name),
				HaveField("ObservedGeneration", planned.ObservedGeneration)))

			endValidation(ctx, validation.Name, v1alpha1.ValidationPhaseSucceeded)
			mustPass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Remediated and validated: Node "+name), HaveField("ObservedGeneration", planned.ObservedGeneration)))
			Expect(sectionOf(ctx, name)).To(Equal(planned))
		})

	It("tests a device on its node", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0")}
		})
		resolvedAfterSuccess(ctx, r, name)

		mustPass(ctx, r, name)

		validation := validationRequest(ctx, ValidationRequestName(name, gpu("GPU-0"), 0))
		Expect(validation).NotTo(BeNil())
		Expect(validation.Spec.Targets).To(Equal([]v1alpha1.ValidationTarget{{Name: name,
			Device: ptr.To(gpu("GPU-0"))}}))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestFailedKeepsNodeQuarantined
	It("fails the remediation when the validation fails, with the results that did not pass", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		validation := ValidationRequestName(name, nodeSelector(name), 0)
		endValidation(ctx, validation, v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationResult{Target: name,
			Test: dcgmDiag, Outcome: v1alpha1.ValidationOutcomeFailed, ErrorCode: "E1", Message: "diag failed"})
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The ValidationRequest "+validation+" failed: "+dcgmDiag+" Failed E1: diag failed"))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	It("passes an entity with no test, with no ValidationRequest", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolvedAfterSuccess(ctx, r, name)

		mustPass(ctx, r, name)

		Expect(validationsOf(ctx, name)).To(BeEmpty())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Remediated with no test: Node "+name))
	})
})

var _ = Describe("Step 4 of the remediation: the condition Remediated", func() {
	It("is InProgress while one entity runs, then Failed with the message of each entity that failed",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
			})
			mustPass(ctx, r, name)

			first := RemediationRequestName(name, gpu("GPU-0"), 0, reset)
			second := RemediationRequestName(name, gpu("GPU-1"), 1, reset)

			reportRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustPass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 1: waiting for the RemediationRequest "+second))

			reportRequest(ctx, second, metav1.ConditionFalse, "", "no plugin")
			mustPass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The RemediationRequest "+first+" failed: reset failed; The RemediationRequest "+second+
					" was refused: no plugin"))
		})
})

var _ = Describe("The stored plan", func() {
	It("ends its work first: the work of a new failure waits, and the stored plan and both generations stay",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{gpuFailure("GPU-0")}
			})
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)
			resetName := RemediationRequestName(name, gpu("GPU-0"), 0, reset)
			remediationSucceeded(ctx, resetName)
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)
			stored := sectionOf(ctx, name)

			setEntries(ctx, name, gpuFailure("GPU-0"), nodeFailure(name, reboot))
			drain(ctx, name)
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)

			Expect(requestsOf(ctx, name)).To(HaveLen(1), "the new failure waits for the work of the stored plan")
			Expect(sectionOf(ctx, name)).To(Equal(stored))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 2"), HaveField("ObservedGeneration", stored.ObservedGeneration)))

			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			rebootName := RemediationRequestName(name, nodeSelector(name), 0, reboot)
			Expect(remediationRequest(ctx, rebootName)).NotTo(BeNil(), "the new plan runs after the stored plan ends")
			incident := getIncident(ctx, name)
			Expect(incident.Status.Remediation).To(Equal(&v1alpha1.RemediationStatus{
				Plan: &v1alpha1.RemediationPlan{Entities: []v1alpha1.PlannedEntity{
					{Type: v1alpha1.IncidentTypeNodeFailed, Index: 0, Selector: nodeSelector(name)}}},
				ObservedGeneration: incident.Generation,
			}))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 1: waiting for the RemediationRequest "+rebootName),
				HaveField("ObservedGeneration", incident.Generation)))
		})
})

var _ = Describe("The names of the requests", func() {
	It("are the hash of the node and the entity, the place of the impact and the action", func() {
		Expect(RemediationRequestName("node-1", gpu("gpu-0"), 0, reset)).To(Equal("47bc483c-0-component-reset"))
		Expect(ValidationRequestName("node-1", gpu("gpu-0"), 0)).To(Equal("47bc483c-0"))
		Expect(RemediationRequestName("node-1", nodeSelector("node-1"), 0, reboot)).To(Equal("c30ab627-0-reboot"))
		Expect(RemediationRequestName("node-2", gpu("gpu-0"), 0, reset)).NotTo(
			Equal(RemediationRequestName("node-1", gpu("gpu-0"), 0, reset)), "a device ID repeats on each node")
		Expect(RemediationRequestName("node-1", gpu("gpu-0"), 1, reset)).To(Equal("47bc483c-1-component-reset"))
	})

	It("find the ended request of a failure that opens again, so the step does not run again: Failed",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, rebootFailure)
			r := newRemediation(policies, clock.RealClock{})
			mustPass(ctx, r, name)
			remediationSucceeded(ctx, RemediationRequestName(name, nodeSelector(name), 0, reboot))
			mustPass(ctx, r, name)
			resolveAll(ctx, name)
			mustPass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))

			setEntries(ctx, name, nodeFailure(name, reboot))
			drain(ctx, name)
			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(requestsOf(ctx, name)).To(HaveLen(1), "no second reboot")
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"stayed open for the cool-down"))
		})
})

var _ = Describe("The order of the steps", func() {
	It("creates the request of a device only after the request on the node ended", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())),
			clocktesting.NewFakePassiveClock(time.Now()))
		name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{openFailure(v1alpha1.IncidentTypeNodeFailed,
				impact(nodeSelector(node), v1alpha1.ScopeNode, reboot),
				impact(gpu("GPU-3"), v1alpha1.ScopeDevice, reset))}
		})

		mustPass(ctx, r, name)

		rebootName := RemediationRequestName(name, nodeSelector(name), 0, reboot)
		resetName := RemediationRequestName(name, gpu("GPU-3"), 1, reset)
		Expect(remediationRequest(ctx, rebootName)).NotTo(BeNil())
		Expect(remediationRequest(ctx, resetName)).To(BeNil(), "the device waits for the step on the node")
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+rebootName))

		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, resetName)).NotTo(BeNil(), "the device step starts after the step on the node")
	})
})
