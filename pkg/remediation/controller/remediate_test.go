package controller

import (
	"fmt"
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

	It("start no work, write nothing, and delete no request while the response is paused", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0")}
		})
		mustPass(ctx, r, name)
		running := remediationRequest(ctx, RequestName(name, gpu("GPU-0"), reset))
		Expect(running).NotTo(BeNil())

		incident := getIncident(ctx, name)
		incident.Spec.ResponsePaused = true
		incident.Spec.Incidents = []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		Expect(env.Client.Update(ctx, incident)).To(Succeed())
		drain(ctx, name)
		paused := getIncident(ctx, name)

		mustPass(ctx, r, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(paused.ResourceVersion), "no write")
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("UID", running.UID)),
			"the running request stays, and no request starts")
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
	It("holds the type of the selected failure, a target with its ladder for each entity, resolved or not, the "+
		"parameters of its rule and the tests of the same rule", func(ctx SpecContext) {
		rule := withTests(remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed)), dcgmDiag)
		rule.Remediation.Parameters = map[string]string{"mode": "warm"}
		r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			failure := gpuFailure("GPU-0", "GPU-1")
			failure.Impact[1].Resolved = true

			return []v1alpha1.IncidentEntry{failure, gpuDegraded("GPU-9")}
		})

		mustPass(ctx, r, name)

		ladder := []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}}
		Expect(sectionOf(ctx, name)).To(Equal(&v1alpha1.RemediationStatus{
			Plan: &v1alpha1.RemediationPlan{
				Type: v1alpha1.IncidentTypeDeviceFailed,
				Targets: []v1alpha1.RemediationTarget{
					{Entity: gpu("GPU-0"), Ladder: ladder},
					{Entity: gpu("GPU-1"), Ladder: ladder},
				},
				Parameters: map[string]string{"mode": "warm"},
				Tests:      []string{dcgmDiag},
			},
			ObservedGeneration: getIncident(ctx, name).Generation,
		}))
	})

	It("holds the validation tests of the impacts of each entity, each once, in the order of the impacts",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed))),
				clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				failure := resolvedOnValidation(gpuFailure("GPU-0"), dcgmDiag, gpuBurn)
				eccError := resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn, bandwidth).Impact[0]
				eccError.Reason = agent + "/EccError"
				failure.Impact = append(failure.Impact, eccError, gpuImpact("GPU-1", v1alpha1.ScopeDevice, reset))

				return []v1alpha1.IncidentEntry{failure}
			})

			mustPass(ctx, r, name)

			ladder := []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}}
			Expect(sectionOf(ctx, name).Plan.Targets).To(Equal([]v1alpha1.RemediationTarget{
				{Entity: gpu("GPU-0"), Ladder: ladder, Tests: []string{dcgmDiag, gpuBurn, bandwidth}},
				{Entity: gpu("GPU-1"), Ladder: ladder},
			}))
		})

	It("merges the ladders of the impacts of an entity: each action once with its first step, the actions of the "+
		"priority list first in its order, then the other actions by name", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{}, reboot, reset)
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			failure := gpuFailure("GPU-0", "GPU-0")
			failure.Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset},
				{Scope: v1alpha1.ScopeDevice, Action: "RUN_FIELDDIAG"}}
			failure.Impact[1].Reason = agent + "/EccError"
			failure.Impact[1].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
				Action: "CONTACT_SUPPORT"}, {Scope: v1alpha1.ScopeNode, Action: reboot},
				{Scope: v1alpha1.ScopeNode, Action: reset}}

			return []v1alpha1.IncidentEntry{failure}
		})

		mustPass(ctx, r, name)

		Expect(sectionOf(ctx, name).Plan.Targets).To(Equal([]v1alpha1.RemediationTarget{{Entity: gpu("GPU-0"),
			Ladder: []v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeNode, Action: reboot},
				{Scope: v1alpha1.ScopeDevice, Action: reset},
				{Scope: v1alpha1.ScopeNode, Action: "CONTACT_SUPPORT"},
				{Scope: v1alpha1.ScopeDevice, Action: "RUN_FIELDDIAG"},
			}}}))
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", RequestName(name, nodeSelector(name), reboot))),
			"the first step of the merged ladder runs")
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
	It("is created for each entity with the name of the node, the entity and the action, and the Incident "+
		"controls it", func(ctx SpecContext) {
		rule := remediateRule("gpus", matchAll())
		rule.Remediation.Parameters = map[string]string{"timeout": "10m"}
		r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		})

		mustPass(ctx, r, name)

		incident := getIncident(ctx, name)
		for _, id := range []string{"GPU-0", "GPU-1"} {
			request := remediationRequest(ctx, RequestName(name, gpu(id), reset))
			Expect(request).NotTo(BeNil(), "the request of %s", id)
			Expect(request.Name).To(MatchRegexp(`^[0-9a-f]{16}-component-reset$`))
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

	It("acts on the node for a step at the scope NODE, also for the impact of a device, and such impacts share one "+
		"request", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{
				gpuImpact("GPU-1", v1alpha1.ScopeNode, reboot), gpuImpact("GPU-2", v1alpha1.ScopeNode, reboot)}}}
		})

		mustPass(ctx, r, name)

		request := remediationRequest(ctx, RequestName(name, nodeSelector(name), reboot))
		Expect(request).NotTo(BeNil())
		Expect(request.Spec.ImpactSelector).To(Equal(nodeSelector(name)))
		Expect(requestsOf(ctx, name)).To(HaveLen(1), "the node reboots once")
	})

	It("waits for the old request of its name to go, and then creates the request again", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		mustPass(ctx, r, name)

		rebootName := RequestName(name, nodeSelector(name), reboot)
		old := remediationRequest(ctx, rebootName)
		old.Finalizers = []string{holdFinalizer}
		Expect(env.Client.Update(ctx, old)).To(Succeed())
		DeferCleanup(release, rebootName)
		Expect(env.Client.Delete(ctx, old)).To(Succeed())
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the old RemediationRequest "+rebootName+" to go"))

		release(ctx, rebootName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, rebootName)).To(And(Not(BeNil()), HaveField("UID", Not(Equal(old.UID)))))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+rebootName))
	})

	It("fails an entity whose request the Incident of another node controls, after the other entities end, and "+
		"leaves that request as it is", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		})
		other := uniqueName("node")
		createNode(ctx, other)
		createIncident(ctx, other, gpuFailure("GPU-0"))
		taken := RequestName(name, gpu("GPU-0"), reset)
		createRequestOf(ctx, other, taken, gpu("GPU-0"), reset)

		mustPass(ctx, r, name)

		free := RequestName(name, gpu("GPU-1"), reset)
		Expect(remediationRequest(ctx, free)).NotTo(BeNil(), "the other entities go on")
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+free))

		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"Cannot remediate gpu GPU-0: ", "Incident "+other), HaveField("Message", Not(ContainSubstring("GPU-1")))))
		Expect(metav1.IsControlledBy(remediationRequest(ctx, taken), getIncident(ctx, other))).To(BeTrue())
	})

	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition false returns allow create - failed
	DescribeTable("fails the remediation when the request ends with no success",
		func(ctx SpecContext, succeeded metav1.ConditionStatus, accepted metav1.ConditionStatus, message string) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, r, name)

			request := RequestName(name, nodeSelector(name), reboot)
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
		Entry("no recovery ladder", nil, "gpu GPU-0 has no first recovery action"),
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

			remediationSucceeded(ctx, RequestName(name, nodeSelector(name), reboot))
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

			request := RequestName(name, nodeSelector(name), reboot)
			remediationSucceeded(ctx, request)
			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The failure of Node "+name+" stayed open for the cool-down of 1m0s after the RemediationRequest "+
					request))
			Expect(validationsOf(ctx, name)).To(BeEmpty())
		})

	It("waits for each device that shares the request on the node, and fails when one of them stays open",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{
					gpuImpact("GPU-1", v1alpha1.ScopeNode, reboot), gpuImpact("GPU-2", v1alpha1.ScopeNode, reboot)}}}
			})
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)

			request := RequestName(name, nodeSelector(name), reboot)
			remediationSucceeded(ctx, request)

			failure := getIncident(ctx, name).Spec.Incidents[0]
			failure.Impact[0].Resolved = true
			setEntries(ctx, name, failure)
			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The failure of Node "+name+" stayed open for the cool-down of 1m0s after the RemediationRequest "+
					request))
		})

	It("does not wait for a target whose open impacts all resolve on the validation: the ValidationRequest starts "+
		"at once, and Remediated is Succeeded while the impacts stay open", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn)}
		})
		mustPass(ctx, r, name)

		request := RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		result := mustPass(ctx, r, name)

		Expect(result.RequeueAfter).To(BeZero(), "no cool-down")
		Expect(validationRequest(ctx, request)).NotTo(BeNil())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 3: waiting for the ValidationRequest "+request))

		endValidation(ctx, request, v1alpha1.ValidationPhaseSucceeded)
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Remediated and validated: gpu GPU-0"))
		Expect(getIncident(ctx, name).Spec.Incidents[0].Impact).To(ConsistOf(HaveField("Resolved", false)),
			"the incident controller resolves the impact, not the remediation")
	})

	It("waits for a target that also has an open impact that does not resolve on the validation, as before, and "+
		"starts the ValidationRequest when the agent resolves that impact", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			failure := resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn)
			eccError := gpuImpact("GPU-0", v1alpha1.ScopeDevice, reset)
			eccError.Reason = agent + "/EccError"
			failure.Impact = append(failure.Impact, eccError)

			return []v1alpha1.IncidentEntry{failure}
		})
		mustPass(ctx, r, name)

		request := RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		result := mustPass(ctx, r, name)

		Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 2: waiting up to 1m0s for the failure of gpu GPU-0 to resolve"))
		Expect(validationsOf(ctx, name)).To(BeEmpty())

		failure := getIncident(ctx, name).Spec.Incidents[0]
		failure.Impact[1].Resolved = true
		setEntries(ctx, name, failure)
		mustPass(ctx, r, name)

		Expect(validationRequest(ctx, request)).NotTo(BeNil())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 3: waiting for the ValidationRequest "+request))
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

			validation := validationRequest(ctx, RequestName(name, nodeSelector(name), reboot))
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

		validation := validationRequest(ctx, RequestName(name, gpu("GPU-0"), reset))
		Expect(validation).NotTo(BeNil())
		Expect(validation.Spec.Targets).To(Equal([]v1alpha1.ValidationTarget{{Name: name,
			Device: ptr.To(gpu("GPU-0"))}}))
	})

	It("tests an entity with the tests of its rule and of its impacts, each once", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedOnValidation(gpuFailure("GPU-0"), dcgmDiag, gpuBurn)}
		})
		mustPass(ctx, r, name)

		request := RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		mustPass(ctx, r, name)

		Expect(validationRequest(ctx, request)).To(HaveField("Spec.Tests", Equal([]string{dcgmDiag, gpuBurn})))
	})

	It("tests a request of the node that devices share with the tests of each device, also with no test in the rule",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				failure := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{
					resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn).Impact[0],
					resolvedOnValidation(gpuFailure("GPU-1"), gpuBurn, bandwidth).Impact[0]}}
				for i := range failure.Impact {
					failure.Impact[i].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
						Action: reboot}}
				}

				return []v1alpha1.IncidentEntry{failure}
			})
			mustPass(ctx, r, name)

			request := RequestName(name, nodeSelector(name), reboot)
			remediationSucceeded(ctx, request)
			mustPass(ctx, r, name)

			Expect(validationRequest(ctx, request)).To(HaveField("Spec.Tests", Equal([]string{gpuBurn, bandwidth})))

			endValidation(ctx, request, v1alpha1.ValidationPhaseSucceeded)
			mustPass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Remediated and validated: Node "+name))
		})

	It("fails an entity with more tests from its rule and its impacts than a ValidationRequest runs, and creates no "+
		"ValidationRequest", func(ctx SpecContext) {
		tests := make([]string, 0, maxTests)
		for i := range maxTests {
			tests = append(tests, fmt.Sprintf("rule-test-%d", i))
		}

		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), tests...)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn)}
		})
		mustPass(ctx, r, name)

		remediationSucceeded(ctx, RequestName(name, gpu("GPU-0"), reset))
		mustPass(ctx, r, name)

		Expect(validationsOf(ctx, name)).To(BeEmpty())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			fmt.Sprintf("gpu GPU-0 has %d validation tests from its rule and its impacts: a ValidationRequest runs at "+
				"most %d", maxTests+1, maxTests)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestFailedKeepsNodeQuarantined
	It("fails the remediation when the validation fails, with the results that did not pass", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		validation := RequestName(name, nodeSelector(name), reboot)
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

			first := RequestName(name, gpu("GPU-0"), reset)
			second := RequestName(name, gpu("GPU-1"), reset)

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
	It("ends its work first at a lower type: the plan of the lower type waits, and the stored plan and both "+
		"generations stay", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0"), nodeFailure(node, reboot)}
		})
		mustPass(ctx, r, name)
		rebootName := RequestName(name, nodeSelector(name), reboot)
		stored := sectionOf(ctx, name)

		setEntries(ctx, name, gpuFailure("GPU-0"), resolved(nodeFailure(name, reboot)))
		drain(ctx, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(HaveLen(1), "the plan of the lower type waits for the stored plan")
		Expect(sectionOf(ctx, name)).To(Equal(stored))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+rebootName),
			HaveField("ObservedGeneration", stored.ObservedGeneration)))

		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)

		resetName := RequestName(name, gpu("GPU-0"), reset)
		Expect(remediationRequest(ctx, resetName)).NotTo(BeNil(), "the new plan runs after the stored plan ends")
		incident := getIncident(ctx, name)
		Expect(incident.Status.Remediation).To(Equal(&v1alpha1.RemediationStatus{
			Plan: &v1alpha1.RemediationPlan{Type: v1alpha1.IncidentTypeDeviceFailed,
				Targets: []v1alpha1.RemediationTarget{{Entity: gpu("GPU-0"),
					Ladder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}}}}},
			ObservedGeneration: incident.Generation,
		}))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+resetName),
			HaveField("ObservedGeneration", incident.Generation)))
	})

	It("stays on a stored plan that failed, at a lower type: Failed holds, and the plan of the lower type does not "+
		"start", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0"), nodeFailure(node, reboot)}
		})
		mustPass(ctx, r, name)
		rebootName := RequestName(name, nodeSelector(name), reboot)
		reportRequest(ctx, rebootName, metav1.ConditionTrue, metav1.ConditionFalse, "BMC error")
		mustPass(ctx, r, name)
		stored := sectionOf(ctx, name)

		setEntries(ctx, name, gpuFailure("GPU-0"), resolved(nodeFailure(name, reboot)))
		drain(ctx, name)
		mustPass(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(HaveLen(1), "no request of the lower type")
		Expect(sectionOf(ctx, name)).To(Equal(stored))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The RemediationRequest "+rebootName+" failed: BMC error"),
			HaveField("ObservedGeneration", stored.ObservedGeneration)))
	})

	It("deletes the requests of the stored plan at a higher type, and starts the new plan at once",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
			})
			mustPass(ctx, r, name)
			first, second := RequestName(name, gpu("GPU-0"), reset), RequestName(name, gpu("GPU-1"), reset)
			remediationSucceeded(ctx, first)
			devices := gpuFailure("GPU-0", "GPU-1")
			devices.Impact[0].Resolved = true
			setEntries(ctx, name, devices)
			mustPass(ctx, r, name)
			Expect(validationRequest(ctx, first)).NotTo(BeNil())

			setEntries(ctx, name, devices, nodeFailure(name, reboot))
			drain(ctx, name)
			mustPass(ctx, r, name)

			Expect(remediationRequest(ctx, first)).To(BeNil())
			Expect(validationRequest(ctx, first)).To(BeNil())
			Expect(remediationRequest(ctx, second)).To(BeNil())
			rebootName := RequestName(name, nodeSelector(name), reboot)
			Expect(remediationRequest(ctx, rebootName)).NotTo(BeNil())
			incident := getIncident(ctx, name)
			Expect(incident.Status.Remediation).To(Equal(&v1alpha1.RemediationStatus{
				Plan: &v1alpha1.RemediationPlan{Type: v1alpha1.IncidentTypeNodeFailed,
					Targets: []v1alpha1.RemediationTarget{{Entity: nodeSelector(name),
						Ladder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}}}},
					Tests: []string{dcgmDiag}},
				ObservedGeneration: incident.Generation,
			}))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Step 1: waiting for the RemediationRequest "+rebootName),
				HaveField("ObservedGeneration", incident.Generation)))
		})

	DescribeTable("deletes the old request, waits for it to go, and then creates the requests of the new plan",
		func(ctx SpecContext, before, after []v1alpha1.IncidentEntry, ids []string) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry { return before })
			mustPass(ctx, r, name)
			first := RequestName(name, gpu("GPU-0"), reset)
			old := remediationRequest(ctx, first)
			stored := sectionOf(ctx, name)

			setEntries(ctx, name, after...)
			drain(ctx, name)
			mustPass(ctx, r, name)

			Expect(requestsOf(ctx, name)).To(BeEmpty(), "the old request goes, and no request starts")
			Expect(sectionOf(ctx, name)).To(Equal(stored))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Waiting for the requests of the old plan to go: "+first),
				HaveField("ObservedGeneration", stored.ObservedGeneration)))

			mustPass(ctx, r, name)

			names := make([]any, 0, len(ids))
			for _, id := range ids {
				names = append(names, HaveField("Name", RequestName(name, gpu(id), reset)))
			}

			Expect(requestsOf(ctx, name)).To(ConsistOf(names...))
			Expect(remediationRequest(ctx, first).UID).NotTo(Equal(old.UID), "a new request of the same name")
			Expect(sectionOf(ctx, name)).To(And(HaveField("Plan.Targets", HaveLen(len(ids))),
				HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))
		},
		Entry("a restart: a second GPU fails later, in the same type",
			[]v1alpha1.IncidentEntry{gpuFailure("GPU-0")}, []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")},
			[]string{"GPU-0", "GPU-1"}),
		Entry("an escalation whose new plan has the name of the old request",
			[]v1alpha1.IncidentEntry{gpuDegraded("GPU-0")},
			[]v1alpha1.IncidentEntry{gpuDegraded("GPU-0"), gpuFailure("GPU-0")}, []string{"GPU-0"}),
	)

	It("ends the stored plan at a lower type, deletes its request, waits for it to go, and then resets the GPU again",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			degraded := gpuDegraded("GPU-0", "GPU-1")
			degraded.Impact[0].Resolved = true
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{gpuFailure("GPU-0"), degraded}
			})
			mustPass(ctx, r, name)

			first := RequestName(name, gpu("GPU-0"), reset)
			old := remediationRequest(ctx, first)
			remediationSucceeded(ctx, first)
			setEntries(ctx, name, resolved(gpuFailure("GPU-0")), degraded)
			drain(ctx, name)
			stored := sectionOf(ctx, name)
			mustPass(ctx, r, name)

			Expect(requestsOf(ctx, name)).To(BeEmpty(), "the request of the stored plan goes")
			Expect(sectionOf(ctx, name).Plan).To(Equal(stored.Plan))
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Waiting for the requests of the old plan to go: "+first))

			mustPass(ctx, r, name)

			Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", first),
				HaveField("Name", RequestName(name, gpu("GPU-1"), reset))))
			Expect(remediationRequest(ctx, first).UID).NotTo(Equal(old.UID), "one more reset of GPU-0")
			Expect(sectionOf(ctx, name)).To(And(HaveField("Plan.Type", v1alpha1.IncidentTypeDeviceDegraded),
				HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))
		})
})

var _ = Describe("The names of the requests", func() {
	It("are the hash of the node and the entity, and the action", func() {
		Expect(RequestName("node-1", gpu("gpu-0"), reset)).To(Equal("e3dc2b97f0fc8f3d-component-reset"))
		Expect(RequestName("node-1", gpu("gpu-0"), reboot)).To(Equal("e3dc2b97f0fc8f3d-reboot"))
		Expect(RequestName("node-1", nodeSelector("node-1"), reboot)).To(Equal("c30ab6276488a926-reboot"))
		Expect(RequestName("node-2", gpu("gpu-0"), reset)).NotTo(
			Equal(RequestName("node-1", gpu("gpu-0"), reset)), "a device ID repeats on each node")
	})

	It("find the ended request of a failure that opens again, so the step does not run again: Failed",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, rebootFailure)
			r := newRemediation(policies, clock.RealClock{})
			mustPass(ctx, r, name)
			remediationSucceeded(ctx, RequestName(name, nodeSelector(name), reboot))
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
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{
				gpuImpact("GPU-3", v1alpha1.ScopeDevice, reset), gpuImpact("GPU-0", v1alpha1.ScopeNode, reboot)}}}
		})

		mustPass(ctx, r, name)

		rebootName := RequestName(name, nodeSelector(name), reboot)
		resetName := RequestName(name, gpu("GPU-3"), reset)
		Expect(remediationRequest(ctx, rebootName)).NotTo(BeNil())
		Expect(remediationRequest(ctx, resetName)).To(BeNil(), "the device waits for the step on the node")
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Step 1: waiting for the RemediationRequest "+rebootName))

		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, resetName)).NotTo(BeNil(), "the device step starts after the step on the node")
	})
})
