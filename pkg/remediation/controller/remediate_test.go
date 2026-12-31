package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var _ = Describe("The preconditions of the remediation", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest/a drain that runs
	// NVSentinel: fault-remediation/pkg/reconciler/max_attempts_e2e_test.go: TestLogCollectorRequeuesDoNotConsumeAttemptBudget
	It("start no work, and write nothing, while the log collection of the generation is not done, also after the drain",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := uniqueName("node")
			createNode(ctx, name)
			createIncident(ctx, name, nodeEntry(name, reboot))
			recordStage(
				ctx,
				name,
				sharedtypes.QuarantineController,
				incidentv1alpha1.ConditionQuarantined,
				incidentv1alpha1.ReasonSucceeded,
			)

			expectNoWrite(ctx, reconciler, name)

			recordStage(
				ctx,
				name,
				sharedtypes.DrainerController,
				incidentv1alpha1.ConditionDrained,
				incidentv1alpha1.ReasonSucceeded,
			)
			expectNoWrite(ctx, reconciler, name)

			recordStage(
				ctx,
				name,
				sharedtypes.LogCollectorController,
				incidentv1alpha1.ConditionLogCollected,
				incidentv1alpha1.ReasonInProgress,
			)
			expectNoWrite(ctx, reconciler, name)
		})

	It("start no work for an Incident that is being deleted", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootEntries)
		markDeleted(ctx, name)

		expectNoWrite(ctx, reconciler, name)
	})

	It("start no work, write nothing, and delete no request while the response is paused", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
			return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0")}
		})
		mustReconcile(ctx, reconciler, name)
		running := getRemediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1))
		Expect(running).NotTo(BeNil())

		incident := getIncident(ctx, name)
		incident.Spec.ResponsePaused = true
		incident.Spec.Incidents = []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0", "GPU-1")}
		Expect(env.Client.Update(ctx, incident)).To(Succeed())
		collectLogs(ctx, name)
		paused := getIncident(ctx, name)

		mustReconcile(ctx, reconciler, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(paused.ResourceVersion), "no write")
		Expect(remediationRequestsOf(ctx, name)).To(
			ConsistOf(HaveField("UID", running.UID)),
			"the running request stays, and no request starts",
		)
	})

	It("follow the stored plan with no new work while Remediated is InProgress and the log collection did not catch up",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, reconciler, name)
			planned, plannedGeneration := remediationStatus(ctx, name), remediatedOf(ctx, name).ObservedGeneration

			setEntries(ctx, name, nodeEntry(name, reboot), gpuEntry("GPU-1"))
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1), "no new plan, so no new request")
			Expect(remediationStatus(ctx, name)).To(Equal(planned), "the stored plan stays")
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Remediate:"),
				HaveField("ObservedGeneration", plannedGeneration),
			), "the condition keeps the generation of the stored plan")
		})
})

var _ = Describe("The plan of the remediation", func() {
	It("holds the type of the selected entry, a target with its ladder for each entity, resolved or not, the "+
		"parameters of its rule and the tests of the same rule, and the revision of each entity: the sum of the "+
		"revisions of the impacts of the entity in both device entries",
		func(ctx SpecContext) {
			rule := withTests(remediateRule("gpus", matchType(incidentv1alpha1.IncidentTypeDeviceFailed)), dcgmDiag)
			rule.Remediation.Parameters = map[string]string{"mode": "warm"}
			policies := loadPolicies(ctx, rule)
			reconciler := newRemediation(policies, clock.RealClock{})
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				entry := gpuEntry("GPU-0", "GPU-1")
				entry.Impact[1].Resolved = true
				entry.Impact[1].Revision = 3

				return []incidentv1alpha1.IncidentEntry{entry, gpuDegraded("GPU-0", "GPU-9")}
			})

			mustReconcile(ctx, reconciler, name)

			ladder := []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: reset}}
			Expect(remediationStatus(ctx, name)).To(Equal(&incidentv1alpha1.RemediationStatus{
				Plan: &incidentv1alpha1.RemediationPlan{
					Type: incidentv1alpha1.IncidentTypeDeviceFailed,
					Targets: []incidentv1alpha1.RemediationTarget{
						{Entity: gpu("GPU-0"), RecoveryLadder: ladder, Revision: 2},
						{Entity: gpu("GPU-1"), RecoveryLadder: ladder, Revision: 3},
					},
					Parameters: map[string]string{"mode": "warm"},
					Tests:      []string{dcgmDiag},
				},
				Rule: rule.Name,
			}))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("holds the validation tests of the impacts of each entity, each once, in the order of the impacts",
		func(ctx SpecContext) {
			rule := remediateRule("gpus", matchType(incidentv1alpha1.IncidentTypeDeviceFailed))
			reconciler := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				entry := resolvedOnValidation(gpuEntry("GPU-0"), dcgmDiag, gpuBurn)
				eccError := resolvedOnValidation(gpuEntry("GPU-0"), gpuBurn, bandwidth).Impact[0]
				eccError.Reason = "EccError"
				entry.Impact = append(entry.Impact, eccError, gpuImpact("GPU-1", incidentv1alpha1.ScopeDevice, reset))

				return []incidentv1alpha1.IncidentEntry{entry}
			})

			mustReconcile(ctx, reconciler, name)

			ladder := []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: reset}}
			Expect(remediationStatus(ctx, name).Plan.Targets).To(Equal([]incidentv1alpha1.RemediationTarget{
				{
					Entity:         gpu("GPU-0"),
					RecoveryLadder: ladder,
					Tests:          []string{dcgmDiag, gpuBurn, bandwidth},
					Revision:       2,
				},
				{Entity: gpu("GPU-1"), RecoveryLadder: ladder, Revision: 1},
			}))
		})

	DescribeTable("merges the ladders of the impacts of an entity on full matches of the action and the scope",
		func(ctx SpecContext, second, merged []incidentv1alpha1.RecoveryStep) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{}, reset)
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				entry := gpuEntry("GPU-0", "GPU-0")
				entry.Impact[0].RecoveryLadder = []incidentv1alpha1.RecoveryStep{
					{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
					{Scope: incidentv1alpha1.ScopeDevice, Action: reset},
				}
				entry.Impact[1].Reason = "EccError"
				entry.Impact[1].RecoveryLadder = second

				return []incidentv1alpha1.IncidentEntry{entry}
			})

			mustReconcile(ctx, reconciler, name)

			Expect(remediationStatus(ctx, name).Plan.Targets).To(Equal([]incidentv1alpha1.RemediationTarget{
				{Entity: gpu("GPU-0"), RecoveryLadder: merged, Revision: 2},
			}))
		},
		Entry(
			"one ladder keeps the order of its agent, also against the priority list",
			[]incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: incidentv1alpha1.ScopeDevice, Action: reset},
			},
			[]incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: incidentv1alpha1.ScopeDevice, Action: reset},
			},
		),
		Entry(
			"several ladders keep each step once, the narrowest scope first, then in the order of the priority list "+
				"and of the action names, so that each device step runs before a step on the node",
			[]incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeNode, Action: reset},
				{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: incidentv1alpha1.ScopeDevice, Action: contactSupport},
			},
			[]incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeDevice, Action: reset},
				{Scope: incidentv1alpha1.ScopeDevice, Action: contactSupport},
				{Scope: incidentv1alpha1.ScopeDevice, Action: fieldDiag},
				{Scope: incidentv1alpha1.ScopeNode, Action: reset},
			},
		),
	)

	It("takes the tests of the top rule with a revalidation policy, also of a rule with no remediation policy, and "+
		"no test when a higher rule turns the revalidation off",
		func(ctx SpecContext) {
			remediate := withTests(remediateRule("remediate", matchAll()), dcgmDiag)
			revalidate := withTests(incidentv1alpha1.PipelineRule{Name: "revalidate", Priority: 10, Match: matchAll()}, gpuBurn)
			off := incidentv1alpha1.PipelineRule{
				Name:         "off",
				Priority:     20,
				Match:        matchType(incidentv1alpha1.IncidentTypeDeviceFailed),
				Revalidation: &incidentv1alpha1.RevalidationPolicy{Enabled: false},
			}
			reconciler := newRemediation(loadPolicies(ctx, remediate, revalidate, off), clock.RealClock{})

			node := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, reconciler, node)
			Expect(remediationStatus(ctx, node).Plan.Tests).
				To(Equal([]string{gpuBurn}), "the revalidation rule of a higher priority")

			device := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))
			mustReconcile(ctx, reconciler, device)
			Expect(remediationStatus(ctx, device).Plan.Tests).To(BeEmpty(), "the top revalidation rule turns the tests off")
		})

	// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_MatchStopsRemediation
	// NVSentinel: tests/fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet
	// NVSentinel: tests/fault_remediation_rule_sets_test.go: TestFaultRemediationStopRuleSet: a matched node gets no CR and reads remediation-stopped
	It("writes nothing, and creates no request, when the rule turns the remediation off", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, incidentv1alpha1.PipelineRule{
			Name:        "off",
			Match:       matchAll(),
			Remediation: &incidentv1alpha1.RemediationPolicy{Enabled: false},
		}), clock.RealClock{})
		name := drainedNode(ctx, rebootEntries)

		expectNoWrite(ctx, reconciler, name)
	})

	It("fails, and shows the error in Remediated with no plan, when a rule reads a label that the Node does not have",
		func(ctx SpecContext) {
			rule := remediateRule("pool", incidentv1alpha1.Match{
				All: []incidentv1alpha1.Rule{{
					Kind:       incidentv1alpha1.RuleKindNode,
					Expression: `node.metadata.labels["pool"] == "gpu"`,
				}},
			})
			reconciler := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)

			_, err := reconcileOnce(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the remediation: failed to evaluate the " +
				"remediation rules")))

			failed := getIncident(ctx, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Cannot plan the remediation: failed to evaluate the remediation rules",
			))
			Expect(failed.Status.Remediation).To(BeNil(), "no plan")

			_, err = reconcileOnce(ctx, reconciler, name)
			Expect(err).To(HaveOccurred())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(failed.ResourceVersion), "the same error writes nothing")
			Expect(remediationRequestsOf(ctx, name)).To(BeEmpty(), "no RemediationRequest")
		})

	It("keeps Remediated at the generation of its stored plan after a plan error of a new generation",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, reconciler, name)
			planned := getIncident(ctx, name)

			entry := nodeEntry(name, reboot)
			entry.Impact[0].Revision = 2
			setEntries(ctx, name, entry)
			collectLogs(ctx, name)
			deleteNode(ctx, name)

			_, err := reconcileOnce(ctx, reconciler, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the remediation: failed to read node")))

			failed := getIncident(ctx, name)
			Expect(failed.Generation).To(BeNumerically(">", planned.Generation))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Cannot plan the remediation: "),
				HaveField("ObservedGeneration", planned.Generation),
			), "the condition keeps the generation of the stored plan")
			Expect(failed.Status.Remediation).To(Equal(planned.Status.Remediation), "the plan stays")
		})

	It("is not made when no entry is open", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootEntries)
		resolveAll(ctx, name)
		collectLogs(ctx, name)

		expectNoWrite(ctx, reconciler, name)
	})
})

var _ = Describe("The Remediate step: the RemediationRequest", func() {
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRs/no CR
	// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateMaintenanceResource_ExistingCRs/CR with the request name, with another spec
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/no status returns skip - in progress
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition unknown returns skip - in progress
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition not found returns skip - in progress
	It("is created with the name of the node, the entity, the action and the revision, with the reference to the "+
		"Incident, which controls it",
		func(ctx SpecContext) {
			rule := remediateRule("gpus", matchAll())
			rule.Remediation.Parameters = map[string]string{"timeout": "10m"}
			reconciler := newRemediation(loadPolicies(ctx, rule), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))

			mustReconcile(ctx, reconciler, name)

			incident := getIncident(ctx, name)
			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			remediationRequest := getRemediationRequest(ctx, first)
			Expect(remediationRequest).NotTo(BeNil())
			Expect(remediationRequest.Name).To(MatchRegexp(`^[0-9a-f]{16}-component-reset-1$`))
			Expect(remediationRequest.Spec).To(Equal(incidentv1alpha1.RemediationRequestSpec{
				IncidentRef:    incidentRefOf(name),
				ImpactSelector: gpu("GPU-0"),
				RecoveryAction: reset,
				Parameters:     map[string]string{"timeout": "10m"},
			}))
			Expect(metav1.IsControlledBy(remediationRequest, incident)).To(BeTrue())
			Expect(remediationRequest.OwnerReferences[0].BlockOwnerDeletion).To(Equal(ptr.To(false)))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Remediate: waiting for the RemediationRequest "+first+" of gpu GPU-0",
				),
				HaveField("ObservedGeneration", incident.Generation),
			))

			mustReconcile(ctx, reconciler, name)
			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1), "a later reconcile creates no second request")

			for _, succeeded := range []metav1.ConditionStatus{"", metav1.ConditionUnknown} {
				reportRemediationRequest(ctx, first, metav1.ConditionTrue, succeeded, "The plugin runs the action")
				mustReconcile(ctx, reconciler, name)
				Expect(remediatedOf(ctx, name)).To(
					beCondition(
						metav1.ConditionFalse,
						incidentv1alpha1.ReasonInProgress,
						"Remediate: waiting for the RemediationRequest "+first,
					),
					"the request has not ended",
				)
			}

			other := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))
			mustReconcile(ctx, reconciler, other)
			Expect(remediationRequestsOf(ctx, other)).To(ConsistOf(HaveField(
				"Name",
				remediationrequests.RequestName(other, gpu("GPU-0"), reset, 1),
			)))
			Expect(remediationrequests.RequestName(other, gpu("GPU-0"), reset, 1)).NotTo(
				Equal(first),
				"a device ID repeats on each node",
			)
		})

	It("waits for the old request of its name to go, and then creates the request again", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, rebootEntries)
		mustReconcile(ctx, reconciler, name)

		rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
		old := getRemediationRequest(ctx, rebootName)
		old.Finalizers = []string{holdFinalizer}
		Expect(env.Client.Update(ctx, old)).To(Succeed())
		DeferCleanup(removeFinalizers, rebootName)
		Expect(env.Client.Delete(ctx, old)).To(Succeed())
		mustReconcile(ctx, reconciler, name)

		Expect(getRemediationRequest(ctx, rebootName)).To(HaveField("UID", old.UID), "no new request while the old one goes")

		removeFinalizers(ctx, rebootName)
		mustReconcile(ctx, reconciler, name)

		Expect(getRemediationRequest(ctx, rebootName)).To(And(Not(BeNil()), HaveField("UID", Not(Equal(old.UID)))))
		Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+rebootName,
		))
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleEvent/Failed RESTART_VM action
	It("fails, and shows the error in Remediated, while the request of an earlier Incident of the node has the name, "+
		"and creates the request after it goes",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)

			earlier := &incidentv1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uniqueName("earlier-incident"))},
			}
			old := &incidentv1alpha1.RemediationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: rebootName},
				Spec: incidentv1alpha1.RemediationRequestSpec{
					IncidentRef:    incidentRefOf(name),
					ImpactSelector: nodeSelector(name),
					RecoveryAction: reboot,
				},
			}
			Expect(controllerutil.SetControllerReference(earlier, old, env.Scheme)).To(Succeed())
			Expect(env.Client.Create(ctx, old)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, old))).To(Succeed())
			})

			for range 2 {
				_, err := reconcileOnce(ctx, reconciler, name)
				Expect(err).To(MatchError(kubeclient.ErrOwnerMismatch))
				Expect(err).NotTo(MatchError(sharederrors.ErrOtherOwner))
			}

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Cannot apply the remediation plan: ",
			))
			Expect(remediatedOf(ctx, name).Message).To(ContainSubstring(rebootName))
			Expect(getIncident(ctx, name).Status.Remediation).To(BeNil(), "no plan before its first steps run")
			Expect(getRemediationRequest(ctx, rebootName)).To(HaveField("UID", old.UID), "the old request stays as it is")

			Expect(env.Client.Delete(ctx, old)).To(Succeed(), "the garbage collector deletes the old request")
			mustReconcile(ctx, reconciler, name)

			created := getRemediationRequest(ctx, rebootName)
			Expect(created).To(HaveField("UID", Not(Equal(old.UID))))
			Expect(metav1.IsControlledBy(created, getIncident(ctx, name))).To(BeTrue())
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest "+rebootName,
			))
		})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPerformRemediationWithUnsupportedAction
	It("fails an impact with no recovery ladder, and creates no request for it", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
			entry := gpuEntry("GPU-0")
			entry.Impact[0].RecoveryLadder = nil

			return []incidentv1alpha1.IncidentEntry{entry}
		})

		mustReconcile(ctx, reconciler, name)

		Expect(remediationRequestsOf(ctx, name)).To(BeEmpty())
		Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			"gpu GPU-0 has no first recovery action",
		))
	})
})

var _ = Describe("The RemediationRequest", func() {
	It("has a required incidentRef: the API server refuses a RemediationRequest with no incidentRef",
		func(ctx SpecContext) {
			remediationRequest := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": incidentv1alpha1.GroupVersion.String(),
				"kind":       "RemediationRequest",
				"metadata":   map[string]any{"name": uniqueName("no-ref")},
				"spec": map[string]any{
					"impactSelector": map[string]any{"kind": incidentv1alpha1.EntityKindNode, "match": "node-a"},
					"recoveryAction": reboot,
				},
			}}

			err := env.Client.Create(ctx, remediationRequest)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the error %v", err)
			Expect(err).To(MatchError(ContainSubstring("spec.incidentRef: Required value")))
		})
})

var _ = Describe("The CoolOff step", func() {
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition true returns allow create - success
	It("waits for the impacts to resolve, at most the cool-down after the success, and requeues at its end",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, reconciler, name)

			remediationSucceeded(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot, 1))
			result := mustReconcile(ctx, reconciler, name)

			Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
			Expect(remediatedOf(ctx, name)).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))
		})

	It("fails the remediation when the cool-down ends with an impact open, and runs no validation",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag))
			name := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, newRemediation(policies, clock.RealClock{}), name)

			requestName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			remediationSucceeded(ctx, requestName)
			mustReconcile(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"The impacts of Node "+name+" stayed open for the cool-down of 1m0s after the RemediationRequest "+
					requestName,
			))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		})

	It("does not wait for a target whose open impacts all resolve on the validation: the ValidationRequest starts "+
		"at once, and Remediated is Succeeded while the impacts stay open",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{resolvedOnValidation(gpuEntry("GPU-0"), gpuBurn)}
			})
			mustReconcile(ctx, reconciler, name)

			requestName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			remediationSucceeded(ctx, requestName)
			result := mustReconcile(ctx, reconciler, name)

			Expect(result.RequeueAfter).To(BeZero(), "no cool-down")
			Expect(getValidationRequest(ctx, requestName)).NotTo(BeNil())
			Expect(remediatedOf(ctx, name)).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))

			endValidation(ctx, requestName, incidentv1alpha1.ValidationPhaseSucceeded)
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Remediated and validated: gpu GPU-0",
			))
			Expect(getIncident(ctx, name).Spec.Incidents[0].Impact).To(
				ConsistOf(HaveField("Resolved", false)),
				"the incident controller resolves the impact, not the remediation",
			)
		})

	It("waits for a target that also has an open impact that does not resolve on the validation, as before, and "+
		"starts the ValidationRequest when the agent resolves that impact",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				entry := resolvedOnValidation(gpuEntry("GPU-0"), gpuBurn)
				eccError := gpuImpact("GPU-0", incidentv1alpha1.ScopeDevice, reset)
				eccError.Reason = "EccError"
				entry.Impact = append(entry.Impact, eccError)

				return []incidentv1alpha1.IncidentEntry{entry}
			})
			mustReconcile(ctx, reconciler, name)

			requestName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 2)
			remediationSucceeded(ctx, requestName)
			result := mustReconcile(ctx, reconciler, name)

			Expect(result.RequeueAfter).To(BeNumerically("~", coolDown, 10*time.Second))
			Expect(remediatedOf(ctx, name)).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

			entry := getIncident(ctx, name).Spec.Incidents[0]
			entry.Impact[1].Resolved = true
			setEntries(ctx, name, entry)
			mustReconcile(ctx, reconciler, name)

			Expect(getValidationRequest(ctx, requestName)).NotTo(BeNil())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress))
		})
})

var _ = Describe("The Validate step", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("tests the node after its impacts resolve, with the tests of the plan and the reference to the Incident, and the "+
		"stored plan stays",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, rebootEntries)
			resolvedAfterSuccess(ctx, reconciler, name)
			planned, plannedGeneration := remediationStatus(ctx, name), remediatedOf(ctx, name).ObservedGeneration

			mustReconcile(ctx, reconciler, name)

			validationRequest := getValidationRequest(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot, 1))
			Expect(validationRequest).NotTo(BeNil())
			Expect(validationRequest.Spec).To(And(
				HaveField("Targets", Equal([]incidentv1alpha1.ValidationTarget{{Name: name}})),
				HaveField("Tests", Equal([]string{dcgmDiag})),
				HaveField("Trigger", incidentv1alpha1.ValidationTriggerRevalidation),
				HaveField("IncidentRef", HaveValue(Equal(incidentRefOf(name)))),
			))
			Expect(metav1.IsControlledBy(validationRequest, getIncident(ctx, name))).To(BeTrue())
			Expect(remediationStatus(ctx, name)).To(Equal(planned))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress),
				HaveField("ObservedGeneration", plannedGeneration),
			))

			endValidation(ctx, validationRequest.Name, incidentv1alpha1.ValidationPhaseSucceeded)
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, "Remediated and validated: Node "+name),
				HaveField("ObservedGeneration", plannedGeneration),
			))
			Expect(remediationStatus(ctx, name)).To(Equal(planned))
		})

	It("tests a device on its node, with the tests of its rule and of its impacts, each once", func(ctx SpecContext) {
		reconciler := newRemediation(
			loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{},
		)
		name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
			return []incidentv1alpha1.IncidentEntry{resolvedOnValidation(gpuEntry("GPU-0"), dcgmDiag, gpuBurn)}
		})
		mustReconcile(ctx, reconciler, name)

		requestName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
		remediationSucceeded(ctx, requestName)
		mustReconcile(ctx, reconciler, name)

		Expect(getValidationRequest(ctx, requestName)).To(And(
			HaveField("Spec.Targets", Equal([]incidentv1alpha1.ValidationTarget{{Name: name, Device: ptr.To(gpu("GPU-0"))}})),
			HaveField("Spec.Tests", Equal([]string{dcgmDiag, gpuBurn})),
		), "the device is tested on its node, with each test once")
	})

	It("fails the remediation when the validation fails, with the results that did not pass", func(ctx SpecContext) {
		reconciler := newRemediation(
			loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{},
		)
		name := drainedNode(ctx, rebootEntries)
		resolvedAfterSuccess(ctx, reconciler, name)
		mustReconcile(ctx, reconciler, name)

		validationName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
		failed := incidentv1alpha1.ValidationResult{
			Target:    name,
			Test:      dcgmDiag,
			Outcome:   incidentv1alpha1.ValidationOutcomeFailed,
			ErrorCode: "E1",
			Message:   "diag failed",
		}
		endValidation(ctx, validationName, incidentv1alpha1.ValidationPhaseFailed, failed)
		mustReconcile(ctx, reconciler, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			"The ValidationRequest "+validationName+" failed: "+dcgmDiag+" Failed E1: diag failed",
		))
	})

	It("fails the remediation when the validation skipped a test of the ValidationRequest, which needs more nodes",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, rebootEntries)
			resolvedAfterSuccess(ctx, reconciler, name)
			mustReconcile(ctx, reconciler, name)

			validationRequest := getValidationRequest(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot, 1))
			Expect(validationRequest).NotTo(BeNil())
			validationRequest.Status.Phase = incidentv1alpha1.ValidationPhaseSucceeded
			validationRequest.Status.Skipped = &incidentv1alpha1.SkippedStatus{Tests: []string{dcgmDiag}}
			Expect(env.Client.Status().Update(ctx, validationRequest)).To(Succeed())
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"The ValidationRequest "+validationRequest.Name+" skipped the tests "+dcgmDiag,
			))
		})
})

var _ = Describe("The condition Remediated", func() {
	// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestCheckCondition/condition false returns allow create - failed
	It("is InProgress while the first entity runs, starts the next entity after it ends, also with Failed, and is "+
		"then Failed with the message of each entity that failed",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0", "GPU-1")}
			})
			mustReconcile(ctx, reconciler, name)

			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			second := remediationrequests.RequestName(name, gpu("GPU-1"), reset, 1)
			Expect(getRemediationRequest(ctx, second)).To(BeNil(), "GPU-1 waits for the ladder of GPU-0")

			reportRemediationRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)
			Expect(getRemediationRequest(ctx, second)).NotTo(BeNil(), "GPU-1 starts after the ladder of GPU-0")
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Remediate: waiting for the RemediationRequest "+first,
			), "the start write stays until the end write")

			reportRemediationRequest(ctx, second, metav1.ConditionFalse, "", "no plugin")
			mustReconcile(ctx, reconciler, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"The RemediationRequest "+first+" failed: reset failed; The RemediationRequest "+second+
					" was refused: no plugin",
			))
		})
})

var _ = Describe("The writes of the remediation", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	It("write the Incident at the start of the ladder and at its end, and not at a step in between",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			drained := getIncident(ctx, name)

			mustReconcile(ctx, reconciler, name)
			started := getIncident(ctx, name)
			Expect(started.ResourceVersion).NotTo(Equal(drained.ResourceVersion), "the start writes")

			remediationSucceeded(ctx, remediationrequests.RequestName(name, nodeSelector(name), reboot, 1))
			mustReconcile(ctx, reconciler, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(started.ResourceVersion), "the CoolOff step writes nothing")

			resolveAll(ctx, name)
			resolved := getIncident(ctx, name)
			mustReconcile(ctx, reconciler, name)

			ended := getIncident(ctx, name)
			Expect(ended.ResourceVersion).NotTo(Equal(resolved.ResourceVersion), "the end writes")
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Remediated with no test: Node "+name,
			))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty(), "an entity with no test passes with no ValidationRequest")
		})
})

var _ = Describe("The stored plan", func() {
	It("ends its work first at a lower type: the plan of the lower type waits, and the stored plan and both "+
		"generations stay",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			reconciler := newRemediation(policies, clock.RealClock{})
			name := drainedNode(ctx, func(nodeName string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0"), nodeEntry(nodeName, reboot)}
			})
			mustReconcile(ctx, reconciler, name)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			stored, storedGeneration := remediationStatus(ctx, name), remediatedOf(ctx, name).ObservedGeneration

			setEntries(ctx, name, gpuEntry("GPU-0"), resolved(nodeEntry(name, reboot)))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1), "the plan of the lower type waits for the stored plan")
			Expect(remediationStatus(ctx, name)).To(Equal(stored))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Remediate: waiting for the RemediationRequest "+rebootName,
				),
				HaveField("ObservedGeneration", storedGeneration),
			))

			remediationSucceeded(ctx, rebootName)
			mustReconcile(ctx, reconciler, name)

			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			Expect(getRemediationRequest(ctx, resetName)).NotTo(BeNil(), "the new plan runs after the stored plan ends")
			incident := getIncident(ctx, name)
			Expect(incident.Status.Remediation).To(Equal(&incidentv1alpha1.RemediationStatus{
				Plan: &incidentv1alpha1.RemediationPlan{
					Type: incidentv1alpha1.IncidentTypeDeviceFailed,
					Targets: []incidentv1alpha1.RemediationTarget{{
						Entity:         gpu("GPU-0"),
						RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: reset}},
						Revision:       1,
					}},
				},
				Rule: "all",
			}))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Remediate: waiting for the RemediationRequest "+resetName,
				),
				HaveField("ObservedGeneration", incident.Generation),
			))
		})

	// NVSentinel: tests/fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed
	It("stays on a stored plan that failed, at a lower type: Failed holds, and the plan of the lower type does not start",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(nodeName string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{gpuEntry("GPU-0"), nodeEntry(nodeName, reboot)}
			})
			mustReconcile(ctx, reconciler, name)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			reportRemediationRequest(ctx, rebootName, metav1.ConditionTrue, metav1.ConditionFalse, "BMC error")
			mustReconcile(ctx, reconciler, name)
			stored, storedGeneration := remediationStatus(ctx, name), remediatedOf(ctx, name).ObservedGeneration

			setEntries(ctx, name, gpuEntry("GPU-0"), resolved(nodeEntry(name, reboot)))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(HaveLen(1), "no request of the lower type")
			Expect(remediationStatus(ctx, name)).To(Equal(stored))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonFailed,
					"The RemediationRequest "+rebootName+" failed: BMC error",
				),
				HaveField("ObservedGeneration", storedGeneration),
			))
		})

	It("waits at a higher type for the running request of an old entity, drops its cool-off, and then runs the new "+
		"steps, with no delete",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			old := getRemediationRequest(ctx, resetName)
			stored, storedGeneration := remediationStatus(ctx, name), remediatedOf(ctx, name).ObservedGeneration

			setEntries(ctx, name, gpuEntry("GPU-0"), nodeEntry(name, reboot))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, rebootName)).To(BeNil(), "the new steps wait")
			Expect(remediationStatus(ctx, name)).To(Equal(stored))
			Expect(remediatedOf(ctx, name)).To(And(
				beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress),
				HaveField("ObservedGeneration", storedGeneration),
			))

			remediationSucceeded(ctx, resetName)
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, rebootName)).NotTo(BeNil())
			Expect(getRemediationRequest(ctx, resetName)).To(HaveField("UID", old.UID), "the reset stays")
			Expect(coolOffOf(ctx, resetName)).To(BeNil(), "the cool-off of the reset is dropped")
			Expect(remediationStatus(ctx, name)).To(HaveField("Plan.Type", incidentv1alpha1.IncidentTypeNodeFailed))
			Expect(remediatedOf(ctx, name)).To(HaveField("ObservedGeneration", getIncident(ctx, name).Generation))
		})

	// NVSentinel: tests/fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion
	// NVSentinel: tests/fault_remediation_inprogress_test.go: TestEventDuringInProgressCRIsRetriedAfterCompletion: event received while CR is InProgress is remediated after the CR completes
	It("adds a later impact of the same entry type to the steps: the running request goes on, with no delete and "+
		"no restart, and the new entity runs after the ladder of the first ends",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			second := remediationrequests.RequestName(name, gpu("GPU-1"), reset, 1)
			old := getRemediationRequest(ctx, first)

			setEntries(ctx, name, gpuEntry("GPU-0", "GPU-1"))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(ConsistOf(HaveField("UID", old.UID)), "GPU-0 goes on, and GPU-1 waits")
			Expect(remediationStatus(ctx, name)).To(HaveField("Plan.Targets", HaveLen(2)))
			Expect(remediatedOf(ctx, name)).To(HaveField("ObservedGeneration", getIncident(ctx, name).Generation))

			remediationSucceeded(ctx, first)

			deviceEntry := gpuEntry("GPU-0", "GPU-1")
			deviceEntry.Impact[0].Resolved = true
			setEntries(ctx, name, deviceEntry)
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, second)).NotTo(BeNil(), "GPU-1 runs after the ladder of GPU-0 ends")
		})

	It("follows only the active request of the old ladder while an entry of a higher type waits for the drain, and "+
		"starts no next step of the old ladder",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			fieldDiagName := remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag, 1)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)

			setEntries(ctx, name, twoDeviceActions("GPU-0"), nodeEntry(name, reboot))
			mustReconcile(ctx, reconciler, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress))

			reportRemediationRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, fieldDiagName)).To(BeNil(), "the old ladder starts no step during the drain")
			Expect(getRemediationRequest(ctx, rebootName)).To(BeNil(), "the reboot waits for the log collection")
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress))

			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, rebootName)).NotTo(BeNil())
			Expect(getRemediationRequest(ctx, fieldDiagName)).To(BeNil())
		})

	It("counts at a lower type the requests that ended before an escalation: with its impact still open, the GPU "+
		"moves to its next device recovery step",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			reconciler := newRemediation(policies, clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)

			remediationSucceeded(ctx, resetName)
			old := getRemediationRequest(ctx, resetName)

			setEntries(ctx, name, twoDeviceActions("GPU-0"), nodeEntry(name, reboot))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)
			remediationSucceeded(ctx, rebootName)

			setEntries(ctx, name, twoDeviceActions("GPU-0"), resolved(nodeEntry(name, reboot)))
			collectLogs(ctx, name)
			mustReconcile(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(getRemediationRequest(ctx, resetName)).To(HaveField("UID", old.UID), "the reset counts, with no second run")
			Expect(coolOffOf(ctx, resetName)).To(And(
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", incidentv1alpha1.ReasonCoolOffFailure),
			))
			Expect(getRemediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag, 1))).NotTo(BeNil())
			Expect(remediationStatus(ctx, name)).To(HaveField("Plan.Type", incidentv1alpha1.IncidentTypeDeviceFailed))
		})
})

var _ = Describe("The ladder of an entity", func() {
	It("moves to the next recovery step when a RemediationRequest fails, and ends Failed when the last one fails too",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			diagName := remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag, 1)

			reportRemediationRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)
			Expect(getRemediationRequest(ctx, diagName)).NotTo(BeNil())
			Expect(remediatedOf(ctx, name)).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))

			reportRemediationRequest(ctx, diagName, metav1.ConditionTrue, metav1.ConditionFalse, "diagnostics failed")
			mustReconcile(ctx, reconciler, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"The RemediationRequest "+diagName+" failed: diagnostics failed",
			))
		})

	It("moves to the next recovery step when the cool-off ends with the impact open, records CoolOffFailure on the "+
		"RemediationRequest, and keeps it when the impact resolves later",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx, remediateRule("all", matchAll()))
			name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
			mustReconcile(ctx, newRemediation(policies, clock.RealClock{}), name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			diagName := remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag, 1)

			remediationSucceeded(ctx, resetName)

			mustReconcile(ctx, newRemediation(policies, afterCoolDown()), name)

			Expect(getRemediationRequest(ctx, diagName)).NotTo(BeNil())
			Expect(coolOffOf(ctx, resetName)).To(And(
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", incidentv1alpha1.ReasonCoolOffFailure),
			))

			resolveAll(ctx, name)
			reportRemediationRequest(ctx, diagName, metav1.ConditionTrue, metav1.ConditionFalse, "diagnostics failed")
			mustReconcile(ctx, newRemediation(policies, clock.RealClock{}), name)

			Expect(coolOffOf(ctx, resetName)).To(HaveField("Reason", incidentv1alpha1.ReasonCoolOffFailure))
			Expect(remediatedOf(ctx, name)).To(
				beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonFailed,
					"The RemediationRequest "+diagName+" failed: diagnostics failed",
				),
				"the failed cool-off stays failed",
			)
		})

	It("moves to the next recovery step when the validation fails", func(ctx SpecContext) {
		reconciler := newRemediation(
			loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
			clock.RealClock{},
		)
		name := drainedNode(ctx, gpuEntries(twoDeviceActions("GPU-0")))
		resolvedAfterSuccess(ctx, reconciler, name)
		mustReconcile(ctx, reconciler, name)

		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
		endValidation(ctx, resetName, incidentv1alpha1.ValidationPhaseFailed)
		mustReconcile(ctx, reconciler, name)

		Expect(getRemediationRequest(ctx, remediationrequests.RequestName(name, gpu("GPU-0"), fieldDiag, 1))).NotTo(BeNil())
	})

	It("runs the ladder of a repeated fault again from its first step, with new requests: the passed validation of "+
		"the earlier revision does not count",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, rebootThenSupport)
			firstReboot := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			secondReboot := remediationrequests.RequestName(name, nodeSelector(name), reboot, 2)
			resolvedAfterSuccess(ctx, reconciler, name)
			mustReconcile(ctx, reconciler, name)
			endValidation(ctx, firstReboot, incidentv1alpha1.ValidationPhaseSucceeded)
			mustReconcile(ctx, reconciler, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded))

			setEntries(ctx, name, reopened(rebootThenSupport(name)[0]))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(
				ConsistOf(HaveField("Name", firstReboot), HaveField("Name", secondReboot)),
				"the reboot runs again, and the next recovery step does not run",
			)

			remediationSucceeded(ctx, secondReboot)
			mustReconcile(ctx, reconciler, name)
			resolveAll(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(validationRequestsOf(ctx, name)).To(
				ConsistOf(HaveField("Name", firstReboot), HaveField("Name", secondReboot)),
				"a new test",
			)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress))
		})

	It("repairs a new impact of an entity after the end of its ladder, with new requests", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		name := drainedNode(ctx, gpuEntries(gpuEntry("GPU-0")))
		firstReset := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
		secondReset := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 2)
		resolvedAfterSuccess(ctx, reconciler, name)
		mustReconcile(ctx, reconciler, name)
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded))

		eccError := gpuImpact("GPU-0", incidentv1alpha1.ScopeDevice, reset)
		eccError.Reason = "EccError"
		entry := resolved(gpuEntry("GPU-0"))
		entry.Impact = append(entry.Impact, eccError)
		setEntries(ctx, name, entry)
		collectLogs(ctx, name)
		mustReconcile(ctx, reconciler, name)

		Expect(remediationRequestsOf(ctx, name)).To(
			ConsistOf(HaveField("Name", firstReset), HaveField("Name", secondReset)),
		)
		Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
			"Remediate: waiting for the RemediationRequest "+secondReset,
		))
	})

	It("fails at a step on a node group, after the steps before it", func(ctx SpecContext) {
		reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
		entry := gpuEntry("GPU-0")
		entry.Impact[0].RecoveryLadder = append(
			entry.Impact[0].RecoveryLadder,
			incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNodeGroup, Action: "RESET_RACK"},
		)
		name := drainedNode(ctx, gpuEntries(entry))
		mustReconcile(ctx, reconciler, name)
		resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)

		reportRemediationRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
		mustReconcile(ctx, reconciler, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
			"The recovery step RESET_RACK of gpu GPU-0 acts on the scope NODE_GROUP, which is wider than the entry "+
				"DeviceFailed: the remediation does not support node groups",
		))
		Expect(remediationRequestsOf(ctx, name)).To(ConsistOf(HaveField("Name", resetName)))
	})

	It("fails before any request an entity whose impacts give a merged ladder of more than 16 steps, and stores it",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, func(string) []incidentv1alpha1.IncidentEntry {
				entry := gpuEntry("GPU-0", "GPU-0")
				entry.Impact[1].Reason = "EccError"
				entry.Impact[0].RecoveryLadder = deviceSteps("FIRST", 9)
				entry.Impact[1].RecoveryLadder = deviceSteps("SECOND", 9)

				return []incidentv1alpha1.IncidentEntry{entry}
			})

			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
				"The recovery ladders of the impacts of gpu GPU-0 have 18 steps together, and a ladder has at most 16",
			))
			Expect(remediationRequestsOf(ctx, name)).To(BeEmpty())
			Expect(remediationStatus(ctx, name).Plan.Targets).To(ConsistOf(HaveField("RecoveryLadder", HaveLen(18))))
		})

	It("starts the ladder of a later impact of the entity only after the active step ends, from its first step",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, rebootEntries)
			mustReconcile(ctx, reconciler, name)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)
			supportName := remediationrequests.RequestName(name, nodeSelector(name), contactSupport, 2)

			setEntries(ctx, name, laterSupportEntries(name)...)
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationRequestsOf(ctx, name)).To(ConsistOf(HaveField("Name", rebootName)), "the new action waits")
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress))

			remediationSucceeded(ctx, rebootName)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationStatus(ctx, name).Plan.Targets[0].RecoveryLadder).To(
				HaveExactElements(
					HaveField("Action", contactSupport),
					HaveField("Action", reboot),
				),
				"the new action comes first in the merged ladder",
			)
			Expect(getRemediationRequest(ctx, supportName)).NotTo(BeNil())
		})
})

var _ = Describe("The escalation of a ladder at a step on the node", func() {
	It("asks for the escalation of the open impact, waits while the impact is open, and ends with success when the "+
		"impact resolves, with the escalation request kept",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(rebootAfterReset("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)

			reportRemediationRequest(ctx, resetName, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Escalate: waiting for the impacts of gpu GPU-0 to resolve, after their escalation for the recovery step "+
					"REBOOT on the node",
			))
			Expect(remediationStatus(ctx, name).Requests).To(Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-0")}))
			Expect(remediationRequestsOf(ctx, name)).To(ConsistOf(HaveField("Name", resetName)), "the node plan does the reboot")

			waiting := getIncident(ctx, name)
			mustReconcile(ctx, reconciler, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the same request again")

			resolveAll(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Remediated with no test: gpu GPU-0",
			))
			Expect(remediationStatus(ctx, name).Requests).To(Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-0")}))
		})

	It("asks for the escalation of a repeated fault with its revision, in place of the request of the earlier "+
		"revision",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(rebootAfterReset("GPU-0")))
			mustReconcile(ctx, reconciler, name)
			reportRemediationRequest(
				ctx,
				remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1),
				metav1.ConditionTrue,
				metav1.ConditionFalse,
				"reset failed",
			)
			mustReconcile(ctx, reconciler, name)
			resolveAll(ctx, name)
			mustReconcile(ctx, reconciler, name)

			setEntries(ctx, name, reopened(rebootAfterReset("GPU-0")))
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)
			reportRemediationRequest(
				ctx,
				remediationrequests.RequestName(name, gpu("GPU-0"), reset, 2),
				metav1.ConditionTrue,
				metav1.ConditionFalse,
				"reset failed",
			)
			mustReconcile(ctx, reconciler, name)

			repeated := escalationOf("GPU-0")
			repeated.Revision = 2
			Expect(remediationStatus(ctx, name).Requests).To(Equal([]incidentv1alpha1.StageRequest{repeated}))
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Escalate: waiting for the impacts of gpu GPU-0",
			))
		})

	It("starts the next entity after the escalation ends, and adds its escalation request to the stored one",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			name := drainedNode(ctx, gpuEntries(rebootAfterReset("GPU-0", "GPU-1")))
			mustReconcile(ctx, reconciler, name)
			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			second := remediationrequests.RequestName(name, gpu("GPU-1"), reset, 1)

			reportRemediationRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)
			Expect(getRemediationRequest(ctx, second)).To(BeNil(), "GPU-1 waits while the impact of GPU-0 is open")

			deviceEntry := rebootAfterReset("GPU-0", "GPU-1")
			deviceEntry.Impact[0].Resolved = true
			setEntries(ctx, name, deviceEntry)
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)
			reportRemediationRequest(ctx, second, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)

			Expect(remediationStatus(ctx, name).Requests).To(Equal([]incidentv1alpha1.StageRequest{
				escalationOf("GPU-0"),
				escalationOf("GPU-1"),
			}))
		})

	It("waits at the escalation of an impact with validation tests until the impact is resolved, after the node "+
		"plan validated the node with the tests of the copy",
		func(ctx SpecContext) {
			reconciler := newRemediation(loadPolicies(ctx, remediateRule("all", matchAll())), clock.RealClock{})
			deviceEntry := resolvedOnValidation(rebootAfterReset("GPU-0", "GPU-1"), gpuBurn)
			name := drainedNode(ctx, gpuEntries(deviceEntry))
			mustReconcile(ctx, reconciler, name)
			first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
			second := remediationrequests.RequestName(name, gpu("GPU-1"), reset, 1)
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 1)

			reportRemediationRequest(ctx, first, metav1.ConditionTrue, metav1.ConditionFalse, "reset failed")
			mustReconcile(ctx, reconciler, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Escalate: waiting for the impacts of gpu GPU-0",
			))
			Expect(remediationStatus(ctx, name).Requests).To(Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-0")}))
			Expect(getRemediationRequest(ctx, second)).To(BeNil(), "the escalation does not end before the impact is resolved")

			copied := copiesOf(name, "GPU-0")
			copied.Impact[0].ValidationTests = []string{gpuBurn}
			setEntries(ctx, name, deviceEntry, copied)
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)
			remediationSucceeded(ctx, rebootName)
			mustReconcile(ctx, reconciler, name)
			endValidation(ctx, rebootName, incidentv1alpha1.ValidationPhaseSucceeded)
			mustReconcile(ctx, reconciler, name)

			Expect(getValidationRequest(ctx, rebootName)).To(HaveField("Spec", And(
				HaveField("Tests", Equal([]string{gpuBurn})),
				HaveField("Targets", Equal([]incidentv1alpha1.ValidationTarget{{Name: name}})),
			)))
			Expect(remediatedOf(ctx, name)).To(beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Remediated and validated: Node "+name,
			))

			deviceEntry.Impact[0].Resolved, copied.Impact[0].Resolved = true, true
			setEntries(ctx, name, deviceEntry, copied)
			collectLogs(ctx, name)
			mustReconcile(ctx, reconciler, name)

			Expect(getRemediationRequest(ctx, second)).NotTo(BeNil(), "the escalation of GPU-0 ends, and GPU-1 starts")
		})

	It("plans one target for the node of a node entry with copies, whatever their entities, and asks for one "+
		"reboot and one validation of the node",
		func(ctx SpecContext) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, func(nodeName string) []incidentv1alpha1.IncidentEntry {
				return []incidentv1alpha1.IncidentEntry{
					rebootAfterReset("GPU-0", "GPU-1"),
					copiesOf(nodeName, "GPU-0", "GPU-1"),
				}
			})
			rebootName := remediationrequests.RequestName(name, nodeSelector(name), reboot, 2)

			resolvedAfterSuccess(ctx, reconciler, name)
			mustReconcile(ctx, reconciler, name)

			Expect(remediationStatus(ctx, name).Plan.Targets).To(Equal([]incidentv1alpha1.RemediationTarget{{
				Entity:         nodeSelector(name),
				RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: reboot}},
				Revision:       2,
			}}))
			Expect(remediationRequestsOf(ctx, name)).To(ConsistOf(HaveField("Name", rebootName)))
			Expect(validationRequestsOf(ctx, name)).To(ConsistOf(HaveField(
				"Spec.Targets",
				Equal([]incidentv1alpha1.ValidationTarget{{Name: name}}),
			)))
		})

	DescribeTable("ends a ladder at an escalation with no open impact as Failed after a failed validation with only "+
		"the tests of the rule, or after a failed step when it escalated nothing, else with success",
		func(
			ctx SpecContext,
			entry incidentv1alpha1.IncidentEntry,
			drive func(ctx context.Context, reconciler *Reconciler, name string),
			remediated gomegatypes.GomegaMatcher,
			requests gomegatypes.GomegaMatcher,
		) {
			reconciler := newRemediation(
				loadPolicies(ctx, withTests(remediateRule("all", matchAll()), dcgmDiag)),
				clock.RealClock{},
			)
			name := drainedNode(ctx, gpuEntries(entry))

			drive(ctx, reconciler, name)

			Expect(remediatedOf(ctx, name)).To(remediated)
			Expect(remediationStatus(ctx, name).Requests).To(requests)
		},
		Entry(
			"a failed validation of the reset, with the impact resolved: no escalation, and no RemediationRequest of "+
				"the reboot",
			rebootAfterReset("GPU-0"),
			func(ctx context.Context, reconciler *Reconciler, name string) {
				failValidation(ctx, reconciler, name)

				Expect(remediationRequestsOf(ctx, name)).To(
					ConsistOf(HaveField("Name", remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1))),
					"the reset is the only RemediationRequest",
				)
			},
			beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, "failed: "+dcgmDiag+" Failed E1: diag failed"),
			BeEmpty(),
		),
		Entry(
			"no failed validation: a reset that fails after its impact resolves keeps its failure: the escalation has "+
				"nothing to do",
			rebootAfterReset("GPU-0"),
			func(ctx context.Context, reconciler *Reconciler, name string) {
				mustReconcile(ctx, reconciler, name)
				resolveAll(ctx, name)
				reportRemediationRequest(
					ctx,
					remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1),
					metav1.ConditionTrue,
					metav1.ConditionFalse,
					"reset failed",
				)
				mustReconcile(ctx, reconciler, name)
			},
			beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, " failed: reset failed"),
			BeEmpty(),
		),
		Entry(
			"a repeated fault whose reset fails after its impact resolves keeps its failure: the escalation of the "+
				"earlier revision does not count",
			rebootAfterReset("GPU-0"),
			func(ctx context.Context, reconciler *Reconciler, name string) {
				mustReconcile(ctx, reconciler, name)
				reportRemediationRequest(
					ctx,
					remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1),
					metav1.ConditionTrue,
					metav1.ConditionFalse,
					"reset failed",
				)
				mustReconcile(ctx, reconciler, name)
				resolveAll(ctx, name)
				mustReconcile(ctx, reconciler, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"Remediated with no test: gpu GPU-0",
				), "the escalation ends the first revision")

				setEntries(ctx, name, reopened(rebootAfterReset("GPU-0")))
				collectLogs(ctx, name)
				mustReconcile(ctx, reconciler, name)
				resolveAll(ctx, name)
				reportRemediationRequest(
					ctx,
					remediationrequests.RequestName(name, gpu("GPU-0"), reset, 2),
					metav1.ConditionTrue,
					metav1.ConditionFalse,
					"reset failed",
				)
				mustReconcile(ctx, reconciler, name)
			},
			beCondition(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, " failed: reset failed"),
			Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-0")}),
		),
		Entry(
			"a passed validation of one GPU, and a second GPU whose reset fails while its impact is open: the "+
				"escalation runs, and the message names each group",
			rebootAfterReset("GPU-0", "GPU-1"),
			func(ctx context.Context, reconciler *Reconciler, name string) {
				first := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
				mustReconcile(ctx, reconciler, name)
				remediationSucceeded(ctx, first)
				mustReconcile(ctx, reconciler, name)

				deviceEntry := rebootAfterReset("GPU-0", "GPU-1")
				deviceEntry.Impact[0].Resolved = true
				setEntries(ctx, name, deviceEntry)
				collectLogs(ctx, name)
				mustReconcile(ctx, reconciler, name)
				endValidation(ctx, first, incidentv1alpha1.ValidationPhaseSucceeded)
				mustReconcile(ctx, reconciler, name)
				reportRemediationRequest(
					ctx,
					remediationrequests.RequestName(name, gpu("GPU-1"), reset, 1),
					metav1.ConditionTrue,
					metav1.ConditionFalse,
					"reset failed",
				)
				mustReconcile(ctx, reconciler, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Escalate: waiting for the impacts of gpu GPU-1",
				))

				resolveAll(ctx, name)
				collectLogs(ctx, name)
				mustReconcile(ctx, reconciler, name)
			},
			beCondition(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Remediated and validated: gpu GPU-0; remediated with no test: gpu GPU-1",
			),
			Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-1")}),
		),
		Entry(
			"tests on the impact: the failed validation gives the open impact to the node, and the escalation ends "+
				"with success when the impact resolves",
			resolvedOnValidation(rebootAfterReset("GPU-0"), gpuBurn),
			func(ctx context.Context, reconciler *Reconciler, name string) {
				resetName := remediationrequests.RequestName(name, gpu("GPU-0"), reset, 1)
				mustReconcile(ctx, reconciler, name)
				remediationSucceeded(ctx, resetName)
				mustReconcile(ctx, reconciler, name)
				failed := incidentv1alpha1.ValidationResult{
					Target:  name,
					Test:    gpuBurn,
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Message: "burn failed",
				}
				endValidation(ctx, resetName, incidentv1alpha1.ValidationPhaseFailed, failed)
				mustReconcile(ctx, reconciler, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Escalate: waiting for the impacts of gpu GPU-0",
				))

				resolveAll(ctx, name)
				mustReconcile(ctx, reconciler, name)
			},
			beCondition(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded),
			Equal([]incidentv1alpha1.StageRequest{escalationOf("GPU-0")}),
		),
	)
})
