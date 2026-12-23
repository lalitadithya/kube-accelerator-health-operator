package controller

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
)

var _ = Describe("The preconditions of the remediation", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest/a drain that runs
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestRunLogCollectorJobErrorScenarios/Log collector job return requeue
	It("start no work, and write nothing, while the log collection of the generation is not done, also after the "+
		"drain", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := uniqueName("node")
		createNode(ctx, name)
		createIncident(ctx, name, nodeFailure(name, reboot))
		recordStage(ctx, name, quarantineStage, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded)

		expectNoWrite(ctx, r, name)

		recordStage(ctx, name, drainStage, v1alpha1.ConditionDrained, v1alpha1.ReasonSucceeded)
		expectNoWrite(ctx, r, name)

		recordStage(ctx, name, logCollectionStage, v1alpha1.ConditionLogCollected, v1alpha1.ReasonInProgress)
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
		running := remediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset))
		Expect(running).NotTo(BeNil())

		incident := getIncident(ctx, name)
		incident.Spec.ResponsePaused = true
		incident.Spec.Incidents = []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		Expect(env.Client.Update(ctx, incident)).To(Succeed())
		collectLogs(ctx, name)
		paused := getIncident(ctx, name)

		mustPass(ctx, r, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(paused.ResourceVersion), "no write")
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("UID", running.UID)),
			"the running request stays, and no request starts")
	})

	It("follow the stored plan with no new work while Remediated is InProgress and the log collection did not catch up",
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
				"Remediate:"), HaveField("ObservedGeneration", planned.ObservedGeneration)))
		})
})

var _ = Describe("The plan of the remediation", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Successful RESTART_VM action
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

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("holds the validation tests of the impacts of each entity, each once, in the order of the impacts",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed))),
				clock.RealClock{})
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				failure := resolvedOnValidation(gpuFailure("GPU-0"), dcgmDiag, gpuBurn)
				eccError := resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn, bandwidth).Impact[0]
				eccError.Reason = "EccError"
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

	DescribeTable("merges the ladders of the impacts of an entity on full matches of the action and the scope",
		func(ctx SpecContext, second, merged []v1alpha1.RecoveryStep) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{}, reset)
			name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
				failure := gpuFailure("GPU-0", "GPU-0")
				failure.Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice,
					Action: fieldDiag}, {Scope: v1alpha1.ScopeDevice, Action: reset}}
				failure.Impact[1].Reason = "EccError"
				failure.Impact[1].RecoveryLadder = second

				return []v1alpha1.IncidentEntry{failure}
			})

			mustPass(ctx, r, name)

			Expect(sectionOf(ctx, name).Plan.Targets).To(Equal([]v1alpha1.RemediationTarget{{Entity: gpu("GPU-0"),
				Ladder: merged}}))
		},
		Entry("one ladder keeps the order of its agent, also against the priority list",
			[]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: v1alpha1.ScopeDevice, Action: reset}},
			[]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: v1alpha1.ScopeDevice, Action: reset}}),
		Entry("several ladders keep each step once, in the order of the priority list, then of the action names",
			[]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reset},
				{Scope: v1alpha1.ScopeDevice, Action: fieldDiag}, {Scope: v1alpha1.ScopeDevice, Action: contactSupport}},
			[]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset},
				{Scope: v1alpha1.ScopeNode, Action: reset}, {Scope: v1alpha1.ScopeDevice, Action: contactSupport},
				{Scope: v1alpha1.ScopeDevice, Action: fieldDiag}}),
	)

	It("gives no test when the revalidation section of the rule is off", func(ctx SpecContext) {
		rule := remediateRule("all", matchAll())
		rule.Revalidation = &v1alpha1.RevalidationSection{Enabled: false}
		r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)

		mustPass(ctx, r, name)

		Expect(sectionOf(ctx, name).Plan.Tests).To(BeEmpty())
	})

	DescribeTable("writes nothing, and creates no request, when no rule turns the remediation on",
		func(ctx SpecContext, rules ...v1alpha1.PipelineRule) {
			r := newRemediation(loadPolicies(ctx, rules...), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)

			expectNoWrite(ctx, r, name)
		},
		Entry("no rule matches the failure", remediateRule("gpus", matchType(v1alpha1.IncidentTypeDeviceFailed))),
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_MatchStopsRemediation
		// NVSentinel: tests/fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet
		// NVSentinel: tests/fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet: a matched node gets no CR and reads remediation-stopped
		Entry("the rule turns the remediation off", v1alpha1.PipelineRule{Name: "off", Match: matchAll(),
			Remediation: &v1alpha1.RemediationSection{Enabled: false}}),
	)

	It("fails, and writes nothing, when a rule reads a label that the Node does not have", func(ctx SpecContext) {
		rule := remediateRule("pool", v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode,
			Expression: `node.metadata.labels["pool"] == "gpu"`}}})
		r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		before := getIncident(ctx, name).ResourceVersion

		for range 2 {
			_, err := pass(ctx, r, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the remediation: failed to evaluate the " +
				"remediation rules")))
		}

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before), "no write")
		Expect(requestsOf(ctx, name)).To(BeEmpty(), "no RemediationRequest")
	})

	It("is not made when no failure is open", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		collectLogs(ctx, name)

		expectNoWrite(ctx, r, name)
	})
})

var _ = Describe("The Remediate step: the RemediationRequest", func() {
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_NewCRCarriesEquivalenceGroupMarker
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget/exact match
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/no status returns skip - in progress
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition unknown returns skip - in progress
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition not found returns skip - in progress
	It("is created with the name of the node, the entity and the action, and the Incident controls it",
		func(ctx SpecContext) {
			rule := remediateRule("gpus", matchAll())
			rule.Remediation.Parameters = map[string]string{"timeout": "10m"}
			r := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(gpuFailure("GPU-0")))

			mustPass(ctx, r, name)

			incident := getIncident(ctx, name)
			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
			request := remediationRequest(ctx, first)
			Expect(request).NotTo(BeNil())
			Expect(request.Name).To(MatchRegexp(`^[0-9a-f]{16}-component-reset$`))
			Expect(request.Spec).To(Equal(v1alpha1.RemediationRequestSpec{ImpactSelector: gpu("GPU-0"),
				RecoveryAction: reset, Parameters: map[string]string{"timeout": "10m"}}))
			Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())
			Expect(request.OwnerReferences[0].BlockOwnerDeletion).To(Equal(ptr.To(false)))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest "+first+" of gpu GPU-0"),
				HaveField("ObservedGeneration", incident.Generation)))

			mustPass(ctx, r, name)
			Expect(requestsOf(ctx, name)).To(HaveLen(1), "a later pass creates no second request")

			for _, succeeded := range []metav1.ConditionStatus{"", metav1.ConditionUnknown} {
				reportRequest(ctx, first, metav1.ConditionTrue, succeeded, "The plugin runs the action")
				mustPass(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"Remediate: waiting for the RemediationRequest "+first), "the request has not ended")
			}

			other := drainedNode(ctx, gpuEntries(gpuFailure("GPU-0")))
			mustPass(ctx, r, other)
			Expect(requestsOf(ctx, other)).To(ConsistOf(HaveField("Name",
				remediationrequests.RequestName(other, gpu("GPU-0"), reset))))
			Expect(remediationrequests.RequestName(other, gpu("GPU-0"), reset)).NotTo(Equal(first),
				"a device ID repeats on each node")
		})

	It("waits for the old request of its name to go, and then creates the request again", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		mustPass(ctx, r, name)

		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		old := remediationRequest(ctx, rebootName)
		old.Finalizers = []string{holdFinalizer}
		Expect(env.Client.Update(ctx, old)).To(Succeed())
		DeferCleanup(release, rebootName)
		Expect(env.Client.Delete(ctx, old)).To(Succeed())
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the old RemediationRequest "+rebootName+" of Node "+name+" to go"))

		release(ctx, rebootName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, rebootName)).To(And(Not(BeNil()), HaveField("UID", Not(Equal(old.UID)))))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+rebootName))
	})

	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRWithSameName_ReusedOnlyForSameTarget/marker for another group
	It("fails an entity whose request the Incident of another node controls, after the other entities end, and "+
		"leaves that request as it is", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		})
		other := uniqueName("node")
		createNode(ctx, other)
		createIncident(ctx, other, gpuFailure("GPU-0"))
		taken := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		createRequestOf(ctx, other, taken, gpu("GPU-0"), reset)

		mustPass(ctx, r, name)

		free := remediationrequests.RequestName(name, gpu("GPU-1"), reset)
		Expect(remediationRequest(ctx, free)).NotTo(BeNil(), "the other entities go on")
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+free))

		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"Cannot remediate gpu GPU-0: ", "Incident "+other), HaveField("Message", Not(ContainSubstring("GPU-1")))))
		Expect(metav1.IsControlledBy(remediationRequest(ctx, taken), getIncident(ctx, other))).To(BeTrue())
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Failed RESTART_VM action
	It("fails with no write while the request of an earlier Incident of the node has the name, and creates the "+
		"request after it goes", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)

		earlier := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name,
			UID: types.UID(uniqueName("earlier-incident"))}}
		old := &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{Name: rebootName},
			Spec: v1alpha1.RemediationRequestSpec{ImpactSelector: nodeSelector(name), RecoveryAction: reboot}}
		Expect(controllerutil.SetControllerReference(earlier, old, env.Scheme)).To(Succeed())
		Expect(env.Client.Create(ctx, old)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, old))).To(Succeed())
		})

		before := getIncident(ctx, name).ResourceVersion

		for range 2 {
			_, err := pass(ctx, r, name)
			Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))
			Expect(err).NotTo(MatchError(kubeclient.ErrOtherOwner))
		}

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before), "no write")
		Expect(remediationRequest(ctx, rebootName)).To(HaveField("UID", old.UID), "the old request stays as it is")

		Expect(env.Client.Delete(ctx, old)).To(Succeed(), "the garbage collector deletes the old request")
		mustPass(ctx, r, name)

		created := remediationRequest(ctx, rebootName)
		Expect(created).To(HaveField("UID", Not(Equal(old.UID))))
		Expect(metav1.IsControlledBy(created, getIncident(ctx, name))).To(BeTrue())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+rebootName))
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPerformRemediationWithUnsupportedAction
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
		Entry("a step with no scope", []v1alpha1.RecoveryStep{{Action: reset}},
			`The recovery step COMPONENT_RESET of gpu GPU-0 has the scope "", which is not DEVICE, NODE or NODE_GROUP`),
	)
})

var _ = Describe("The CoolOff step", func() {
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition true returns allow create - success
	It("waits for the failure to resolve, at most the cool-down after the success, and requeues at its end",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, r, name)

			remediationSucceeded(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot))
			result := mustPass(ctx, r, name)

			Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"CoolOff: waiting up to 1m0s for the failure of Node "+name+" to resolve"))
		})

	It("fails the remediation when the cool-down ends with the failure open, and runs no validation",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag))
			name := drainedNode(ctx, rebootFailure)
			mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)

			request := remediationrequests.RequestName(name, nodeSelector(name), reboot)
			remediationSucceeded(ctx, request)
			mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The failure of Node "+name+" stayed open for the cool-down of 1m0s after the RemediationRequest "+
					request))
			Expect(validationsOf(ctx, name)).To(BeEmpty())
		})

	It("does not wait for a target whose open impacts all resolve on the validation: the ValidationRequest starts "+
		"at once, and Remediated is Succeeded while the impacts stay open", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn)}
		})
		mustPass(ctx, r, name)

		request := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		result := mustPass(ctx, r, name)

		Expect(result.RequeueAfter).To(BeZero(), "no cool-down")
		Expect(validationRequest(ctx, request)).NotTo(BeNil())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Validate: waiting for the ValidationRequest "+request))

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
			eccError.Reason = "EccError"
			failure.Impact = append(failure.Impact, eccError)

			return []v1alpha1.IncidentEntry{failure}
		})
		mustPass(ctx, r, name)

		request := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		result := mustPass(ctx, r, name)

		Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"CoolOff: waiting up to 1m0s for the failure of gpu GPU-0 to resolve"))
		Expect(validationsOf(ctx, name)).To(BeEmpty())

		failure := getIncident(ctx, name).Spec.Incidents[0]
		failure.Impact[1].Resolved = true
		setEntries(ctx, name, failure)
		mustPass(ctx, r, name)

		Expect(validationRequest(ctx, request)).NotTo(BeNil())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Validate: waiting for the ValidationRequest "+request))
	})
})

var _ = Describe("The Validate step", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("tests the node after its failure resolves, with the tests of the plan, and the stored plan stays",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{})
			name := drainedNode(ctx, rebootFailure)
			resolvedAfterSuccess(ctx, r, name)
			planned := sectionOf(ctx, name)

			mustPass(ctx, r, name)

			validation := validationRequest(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot))
			Expect(validation).NotTo(BeNil())
			Expect(validation.Spec).To(And(
				HaveField("Targets", Equal([]v1alpha1.ValidationTarget{{Name: name}})),
				HaveField("Tests", Equal([]string{dcgmDiag})),
				HaveField("Trigger", v1alpha1.ValidationTriggerRevalidation)))
			Expect(metav1.IsControlledBy(validation, getIncident(ctx, name))).To(BeTrue())
			Expect(sectionOf(ctx, name)).To(Equal(planned))
			Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Validate: waiting for the ValidationRequest "+validation.Name),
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

		validation := validationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset))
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

		request := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		remediationSucceeded(ctx, request)
		mustPass(ctx, r, name)

		Expect(validationRequest(ctx, request)).To(HaveField("Spec.Tests", Equal([]string{dcgmDiag, gpuBurn})))
	})

	It("fails an entity with more tests from its rule and its impacts than a ValidationRequest runs, and creates no "+
		"ValidationRequest", func(ctx SpecContext) {
		tests := make([]string, 0, steps.MaxTests)
		for i := range steps.MaxTests {
			tests = append(tests, fmt.Sprintf("rule-test-%d", i))
		}

		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), tests...)),
			clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{resolvedOnValidation(gpuFailure("GPU-0"), gpuBurn)}
		})
		mustPass(ctx, r, name)

		remediationSucceeded(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset))
		mustPass(ctx, r, name)

		Expect(validationsOf(ctx, name)).To(BeEmpty())
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			fmt.Sprintf("gpu GPU-0 has %d validation tests from its rule and its impacts: a ValidationRequest runs at "+
				"most %d", steps.MaxTests+1, steps.MaxTests)))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate leaves the cordon and taints after failure
	It("fails the remediation when the validation fails, with the results that did not pass", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		validation := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		endValidation(ctx, validation, v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationResult{Target: name,
			Test: dcgmDiag, Outcome: v1alpha1.ValidationOutcomeFailed, ErrorCode: "E1", Message: "diag failed"})
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The ValidationRequest "+validation+" failed: "+dcgmDiag+" Failed E1: diag failed"))
	})

	It("fails the remediation when the lifecycle stage skipped the node of the ValidationRequest, which it did not "+
		"test", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		validation := validationRequest(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot))
		Expect(validation).NotTo(BeNil())
		validation.Status.Phase = v1alpha1.ValidationPhaseSucceeded
		validation.Status.Skipped = &v1alpha1.SkippedStatus{Nodes: []string{name}}
		Expect(env.Client.Status().Update(ctx, validation)).To(Succeed())
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The ValidationRequest "+validation.Name+" did not test its node: it no longer exists"))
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

var _ = Describe("The condition Remediated", func() {
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition false returns allow create - failed
	It("is InProgress while the first entity runs, starts the next entity after it ends, also with Failed, and is "+
		"then Failed with the message of each entity that failed", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0", "GPU-1")}
		})
		mustPass(ctx, r, name)

		first := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		second := remediationrequests.RequestName(name, gpu("GPU-1"), reset)
		Expect(remediationRequest(ctx, second)).To(BeNil(), "GPU-1 waits for the ladder of GPU-0")

		reportRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+second))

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
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		stored := sectionOf(ctx, name)

		setEntries(ctx, name, gpuFailure("GPU-0"), resolved(nodeFailure(name, reboot)))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(HaveLen(1), "the plan of the lower type waits for the stored plan")
		Expect(sectionOf(ctx, name)).To(Equal(stored))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+rebootName),
			HaveField("ObservedGeneration", stored.ObservedGeneration)))

		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)

		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		Expect(remediationRequest(ctx, resetName)).NotTo(BeNil(), "the new plan runs after the stored plan ends")
		incident := getIncident(ctx, name)
		Expect(incident.Status.Remediation).To(Equal(&v1alpha1.RemediationStatus{
			Plan: &v1alpha1.RemediationPlan{Type: v1alpha1.IncidentTypeDeviceFailed,
				Targets: []v1alpha1.RemediationTarget{{Entity: gpu("GPU-0"),
					Ladder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: reset}}}}},
			ObservedGeneration: incident.Generation,
		}))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+resetName),
			HaveField("ObservedGeneration", incident.Generation)))
	})

	// NVSentinel: tests/fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed
	// NVSentinel: tests/fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: recovering GPU1 recomputes label off remediation-failed
	It("stays on a stored plan that failed, at a lower type: Failed holds, and the plan of the lower type does not "+
		"start", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{gpuFailure("GPU-0"), nodeFailure(node, reboot)}
		})
		mustPass(ctx, r, name)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		reportRequest(ctx, rebootName, metav1.ConditionTrue, metav1.ConditionFalse, "BMC error")
		mustPass(ctx, r, name)
		stored := sectionOf(ctx, name)

		setEntries(ctx, name, gpuFailure("GPU-0"), resolved(nodeFailure(name, reboot)))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(HaveLen(1), "no request of the lower type")
		Expect(sectionOf(ctx, name)).To(Equal(stored))
		Expect(remediatedOf(ctx, name)).To(And(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The RemediationRequest "+rebootName+" failed: BMC error"),
			HaveField("ObservedGeneration", stored.ObservedGeneration)))
	})

	It("waits at a higher type for the running request of an old entity, drops its cool-off, and then runs the new "+
		"steps, with no delete", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(gpuFailure("GPU-0")))
		mustPass(ctx, r, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		old := remediationRequest(ctx, resetName)
		stored := sectionOf(ctx, name)

		setEntries(ctx, name, gpuFailure("GPU-0"), nodeFailure(name, reboot))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, rebootName)).To(BeNil(), "the new steps wait")
		Expect(sectionOf(ctx, name)).To(Equal(stored))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Waiting for the RemediationRequest "+resetName+" of the old steps to end"))

		remediationSucceeded(ctx, resetName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, rebootName)).NotTo(BeNil())
		Expect(remediationRequest(ctx, resetName)).To(HaveField("UID", old.UID), "the reset stays")
		Expect(coolOffOf(ctx, resetName)).To(BeNil(), "the cool-off of the reset is dropped")
		Expect(sectionOf(ctx, name)).To(And(HaveField("Plan.Type", v1alpha1.IncidentTypeNodeFailed),
			HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))
	})

	// NVSentinel: tests/fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion
	// NVSentinel: tests/fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("adds a later failure of the same type to the steps: the running request goes on, with no delete and no "+
		"restart, and the new entity runs after the ladder of the first ends", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(gpuFailure("GPU-0")))
		mustPass(ctx, r, name)
		first := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		second := remediationrequests.RequestName(name, gpu("GPU-1"), reset)
		old := remediationRequest(ctx, first)

		setEntries(ctx, name, gpuFailure("GPU-0", "GPU-1"))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("UID", old.UID)), "GPU-0 goes on, and GPU-1 waits")
		Expect(sectionOf(ctx, name)).To(And(HaveField("Plan.Targets", HaveLen(2)),
			HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))

		remediationSucceeded(ctx, first)
		devices := gpuFailure("GPU-0", "GPU-1")
		devices.Impact[0].Resolved = true
		setEntries(ctx, name, devices)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, second)).NotTo(BeNil(), "GPU-1 runs after the ladder of GPU-0 ends")
	})

	It("keeps at a higher type the running request of an entity that the new steps also have: no delete and no "+
		"second request", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(gpuDegraded("GPU-0")))
		mustPass(ctx, r, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		old := remediationRequest(ctx, resetName)

		setEntries(ctx, name, gpuDegraded("GPU-0"), gpuFailure("GPU-0"))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("UID", old.UID)))
		Expect(sectionOf(ctx, name)).To(And(HaveField("Plan.Type", v1alpha1.IncidentTypeDeviceFailed),
			HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+resetName))
	})

	It("counts at a lower type the requests that ended before an escalation: with its fault still open, the GPU "+
		"moves to its next device rung", func(ctx SpecContext) {
		policies := loadPolicies(ctx, remediateRule("all", matchAll()))
		r := newRemediation(policies, clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
		mustPass(ctx, r, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		remediationSucceeded(ctx, resetName)
		old := remediationRequest(ctx, resetName)

		setEntries(ctx, name, twoDeviceActions("GPU-0"), nodeFailure(name, reboot))
		collectLogs(ctx, name)
		mustPass(ctx, r, name)
		remediationSucceeded(ctx, rebootName)

		setEntries(ctx, name, twoDeviceActions("GPU-0"), resolved(nodeFailure(name, reboot)))
		collectLogs(ctx, name)
		mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

		Expect(remediationRequest(ctx, resetName)).To(HaveField("UID", old.UID), "the reset counts, with no second run")
		Expect(coolOffOf(ctx, resetName)).To(And(HaveField("Status", metav1.ConditionFalse),
			HaveField("Reason", v1alpha1.ReasonCoolOffFailure)))
		Expect(remediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag))).NotTo(BeNil())
		Expect(sectionOf(ctx, name)).To(HaveField("Plan.Type", v1alpha1.IncidentTypeDeviceFailed))
	})
})

var _ = Describe("The ladder of an entity", func() {
	It("moves to the next rung when a RemediationRequest fails, and ends Failed when the last rung fails too",
		func(ctx SpecContext) {
			r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
			mustPass(ctx, r, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
			diagName := remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag)

			reportRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustPass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest "+diagName))

			reportRequest(ctx, diagName, metav1.ConditionTrue, metav1.ConditionFalse, "diagnostics failed")
			mustPass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The RemediationRequest "+diagName+" failed: diagnostics failed"))
		})

	It("moves to the next rung when the cool-off ends with the fault open, records CoolOffFailure on the request, and "+
		"keeps it when the fault resolves later", func(ctx SpecContext) {
		policies := loadPolicies(ctx, remediateRule("all", matchAll()))
		name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
		mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		diagName := remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag)
		remediationSucceeded(ctx, resetName)

		mustPass(ctx, newRemediation(policies, afterCoolDown()), name)

		Expect(remediationRequest(ctx, diagName)).NotTo(BeNil())
		Expect(coolOffOf(ctx, resetName)).To(And(HaveField("Status", metav1.ConditionFalse),
			HaveField("Reason", v1alpha1.ReasonCoolOffFailure)))

		resolveAll(ctx, name)
		reportRequest(ctx, diagName, metav1.ConditionTrue, metav1.ConditionFalse, "diagnostics failed")
		mustPass(ctx, newRemediation(policies, clock.RealClock{}), name)

		Expect(coolOffOf(ctx, resetName)).To(HaveField("Reason", v1alpha1.ReasonCoolOffFailure))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The RemediationRequest "+diagName+" failed: diagnostics failed"), "the failed cool-off stays failed")
	})

	It("moves to the next rung when the validation fails", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		endValidation(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset), v1alpha1.ValidationPhaseFailed)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag))).NotTo(BeNil())
	})

	It("moves to the next rung when the fault comes back after a passed validation", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootThenSupport)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		supportName := remediationrequests.RequestName(name, nodeSelector(name), contactSupport)
		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))

		setEntries(ctx, name, rebootThenSupport(name)...)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", rebootName), HaveField("Name", supportName)),
			"the next rung runs, and the reboot does not run again")
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+supportName))
	})

	It("fails at a step on a node group, after the steps before it", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		failure := gpuFailure("GPU-0")
		failure.Impact[0].RecoveryLadder = append(failure.Impact[0].RecoveryLadder,
			v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNodeGroup, Action: "RESET_RACK"})
		name := drainedNode(ctx, gpuEntries(failure))
		mustPass(ctx, r, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)

		reportRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The recovery step RESET_RACK of gpu GPU-0 acts on the scope NODE_GROUP, which is wider than the failure "+
				"DeviceFailed: the remediation does not support node groups"))
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", resetName)))
	})

	It("starts a new earlier action of the ladder only after the active step ends", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootFailure)
		mustPass(ctx, r, name)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		supportName := remediationrequests.RequestName(name, nodeSelector(name), contactSupport)

		setEntries(ctx, name, laterSupportFailure(name)...)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(sectionOf(ctx, name).Plan.Targets[0].Ladder).To(HaveExactElements(HaveField("Action", contactSupport),
			HaveField("Action", reboot)), "the new action comes first in the merged ladder")
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", rebootName)), "the new action waits")

		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, supportName)).NotTo(BeNil())
	})
})

var _ = Describe("The hand-off of a ladder at a step on the node", func() {
	It("asks for the escalation of the open impact, waits while the fault is open, and ends with success when the "+
		"fault resolves, with the request kept", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(rebootAfterReset("GPU-0")))
		mustPass(ctx, r, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)

		reportRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Escalate: waiting for the failure of gpu GPU-0 to resolve, after its escalation for the recovery step "+
				"REBOOT on the node"))
		Expect(sectionOf(ctx, name).Requests).To(Equal([]v1alpha1.StageRequest{escalationOf("GPU-0")}))
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", resetName)), "the node plan does the reboot")

		waiting := getIncident(ctx, name)
		mustPass(ctx, r, name)
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the same request again")

		resolveAll(ctx, name)
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Remediated with no test: gpu GPU-0"))
		Expect(sectionOf(ctx, name).Requests).To(Equal([]v1alpha1.StageRequest{escalationOf("GPU-0")}))
	})

	It("starts the next entity after the hand-off ends, and adds its request to the stored one", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(rebootAfterReset("GPU-0", "GPU-1")))
		mustPass(ctx, r, name)
		first := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		second := remediationrequests.RequestName(name, gpu("GPU-1"), reset)
		reportRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)
		Expect(remediationRequest(ctx, second)).To(BeNil(), "GPU-1 waits while the fault of GPU-0 is open")

		devices := rebootAfterReset("GPU-0", "GPU-1")
		devices.Impact[0].Resolved = true
		setEntries(ctx, name, devices)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)
		reportRequest(ctx, second, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)

		Expect(sectionOf(ctx, name).Requests).To(Equal([]v1alpha1.StageRequest{escalationOf("GPU-0"),
			escalationOf("GPU-1")}))
	})

	It("waits at the hand-off of a fault with validation tests until the fault is resolved, after the node plan "+
		"validated the node with the tests of the copy", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		devices := resolvedOnValidation(rebootAfterReset("GPU-0", "GPU-1"), gpuBurn)
		name := drainedNode(ctx, gpuEntries(devices))
		mustPass(ctx, r, name)
		first := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
		second := remediationrequests.RequestName(name, gpu("GPU-1"), reset)
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)
		reportRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustPass(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Escalate: waiting for the failure of gpu GPU-0"))
		Expect(sectionOf(ctx, name).Requests).To(Equal([]v1alpha1.StageRequest{escalationOf("GPU-0")}))
		Expect(remediationRequest(ctx, second)).To(BeNil(), "the hand-off does not end before the fault is resolved")

		copied := copiesOf(name, "GPU-0")
		copied.Impact[0].ValidationTests = []string{gpuBurn}
		setEntries(ctx, name, devices, copied)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)
		remediationSucceeded(ctx, rebootName)
		mustPass(ctx, r, name)
		endValidation(ctx, rebootName, v1alpha1.ValidationPhaseSucceeded)
		mustPass(ctx, r, name)

		Expect(validationRequest(ctx, rebootName)).To(HaveField("Spec", And(
			HaveField("Tests", Equal([]string{gpuBurn})),
			HaveField("Targets", Equal([]v1alpha1.ValidationTarget{{Name: name}})))))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Remediated and validated: Node "+name))

		devices.Impact[0].Resolved, copied.Impact[0].Resolved = true, true
		setEntries(ctx, name, devices, copied)
		collectLogs(ctx, name)
		mustPass(ctx, r, name)

		Expect(remediationRequest(ctx, second)).NotTo(BeNil(), "the hand-off of GPU-0 ends, and GPU-1 starts")
	})

	It("plans one target for the node of a node failure with copies, whatever their entities, and asks for one "+
		"reboot and one validation of the node", func(ctx SpecContext) {
		r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{})
		name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{rebootAfterReset("GPU-0", "GPU-1"), copiesOf(node, "GPU-0", "GPU-1")}
		})
		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot)

		resolvedAfterSuccess(ctx, r, name)
		mustPass(ctx, r, name)

		Expect(sectionOf(ctx, name).Plan.Targets).To(Equal([]v1alpha1.RemediationTarget{{Entity: nodeSelector(name),
			Ladder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}}}}))
		Expect(requestsOf(ctx, name)).To(ConsistOf(HaveField("Name", rebootName)))
		Expect(validationsOf(ctx, name)).To(ConsistOf(HaveField("Spec.Targets",
			Equal([]v1alpha1.ValidationTarget{{Name: name}}))))
	})

	DescribeTable("ends a ladder at a hand-off with no open impact as Failed after a failed validation with only the "+
		"tests of the rule, else with success",
		func(ctx SpecContext, failure v1alpha1.IncidentEntry, drive func(ctx context.Context, r *Reconciler,
			name string), remediated, requests gomegatypes.GomegaMatcher) {
			r := newRemediation(loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(failure))

			drive(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(remediated)
			Expect(sectionOf(ctx, name).Requests).To(requests)
		},
		Entry("a failed validation of the reset, with the fault resolved",
			rebootAfterReset("GPU-0"), failValidation,
			beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed, "failed: "+dcgmDiag+" Failed E1: diag failed"),
			BeEmpty()),
		Entry("a failed second device action after the failed validation of the reset, with the result of the "+
			"validation", withReboot(twoDeviceActions("GPU-0")),
			func(ctx context.Context, r *Reconciler, name string) {
				failValidation(ctx, r, name)
				reportRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag),
					metav1.ConditionTrue, metav1.ConditionFalse, "diagnostics failed")
				mustPass(ctx, r, name)
			},
			beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed, "failed: "+dcgmDiag+" Failed E1: diag failed"),
			BeEmpty()),
		Entry("no failed validation: a reset that fails after its fault resolves ends the ladder with no test",
			rebootAfterReset("GPU-0"),
			func(ctx context.Context, r *Reconciler, name string) {
				mustPass(ctx, r, name)
				resolveAll(ctx, name)
				reportRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset), metav1.ConditionTrue,
					metav1.ConditionFalse, "reset failed")
				mustPass(ctx, r, name)
			},
			beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "Remediated with no test: gpu GPU-0"),
			BeEmpty()),
		Entry("a passed validation of one GPU, and a reset of a second GPU that fails after its fault resolves: the "+
			"message names each group", rebootAfterReset("GPU-0", "GPU-1"),
			func(ctx context.Context, r *Reconciler, name string) {
				resolvedAfterSuccess(ctx, r, name)
				mustPass(ctx, r, name)
				endValidation(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset),
					v1alpha1.ValidationPhaseSucceeded)
				mustPass(ctx, r, name)
				reportRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-1"), reset), metav1.ConditionTrue,
					metav1.ConditionFalse, "reset failed")
				mustPass(ctx, r, name)
			},
			beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Remediated and validated: gpu GPU-0; remediated with no test: gpu GPU-1"),
			BeEmpty()),
		Entry("tests on the impact: the failed validation gives the open impact to the node, and the hand-off ends "+
			"with success when the impact resolves", resolvedOnValidation(rebootAfterReset("GPU-0"), gpuBurn),
			func(ctx context.Context, r *Reconciler, name string) {
				resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset)
				mustPass(ctx, r, name)
				remediationSucceeded(ctx, resetName)
				mustPass(ctx, r, name)
				endValidation(ctx, resetName, v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationResult{Target: name,
					Test: gpuBurn, Outcome: v1alpha1.ValidationOutcomeFailed, Message: "burn failed"})
				mustPass(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"Escalate: waiting for the failure of gpu GPU-0"))

				resolveAll(ctx, name)
				mustPass(ctx, r, name)
			},
			beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded),
			Equal([]v1alpha1.StageRequest{escalationOf("GPU-0")})),
	)
})
