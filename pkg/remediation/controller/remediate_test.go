package controller

import (
	"context"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The remediation of a node", func() {
	Context("before the decision", func() {
		// The stage reads the quarantine only through the drain: the drain stage writes nothing while the quarantine
		// does not hold the node, so the condition Drained does not have the generation of the Incident.
		DescribeTable("decides nothing, and writes nothing, while the quarantine does not hold the node",
			func(ctx SpecContext, reason string, entries func(node string) []v1alpha1.IncidentEntry) {
				r, _ := remediating(ctx)
				name := uniqueName("node")
				createNode(ctx, name, nil)
				createIncident(ctx, name, entries(name)...)
				endQuarantine(ctx, name, reason)
				before := getIncident(ctx, name)

				pass(ctx, r, name)

				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest/a released quarantine
			Entry("the quarantine stage released the node", v1alpha1.ReasonUnquarantined, rebootFailure),
			Entry("the failures were resolved before the quarantine applied", v1alpha1.ReasonSkipped,
				func(node string) []v1alpha1.IncidentEntry {
					return []v1alpha1.IncidentEntry{resolved(nodeFailure(node, reboot))}
				}),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconcile_AlreadyDrainedEventWithStaleStateLabel_RemediatesOnlyActiveUnhealthyEvent/quarantine ended before the first attempt
		// fault-remediation decides nothing after the end of the quarantine. Here an uncordon does not end the
		// quarantine, so the stage decides.
		It("decides the remediation when someone uncordons the node", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			uncordon(ctx, name)

			decideOnce(ctx, r, name)
		})

		// The drain check runs before the rules. The stage waits with no write while the drain runs, or retries after
		// a failure. A policy that stops the drain gives no condition Drained: the stage then writes nothing either.
		DescribeTable("decides nothing, and writes nothing, before the drain is done",
			func(ctx SpecContext, drained func(ctx context.Context, name string)) {
				r, _ := remediating(ctx)
				name := uniqueName("node")
				createNode(ctx, name, nil)
				createIncident(ctx, name, rebootFailure(name)...)
				quarantine(ctx, name)
				drained(ctx, name)
				before := getIncident(ctx, name)

				pass(ctx, r, name)

				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest/a drain that runs
			Entry("a drain that runs", func(ctx context.Context, name string) {
				recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			}),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestDrainOf_Views_NeedASucceededRecordOfTheSession/Failed record
			Entry("a drain that cannot run", func(ctx context.Context, name string) {
				recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonFailed)
			}),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestDrainOf_Views_NeedASucceededRecordOfTheSession/stopped
			Entry("a drain that the policy stops: no condition Drained", func(context.Context, string) {}),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestDrainOf_Views_NeedASucceededRecordOfTheSession/Succeeded record of an earlier session
		// BUG: next iteration: drain escalation and multiple faults. The drain of an earlier quarantine of the Incident
		// counts for a new quarantine. A remediation that the resolution skipped has no section, so a failure that
		// opens again gets a new decision. The quarantine stage quarantines the node again on the same Incident, and
		// the drain stage records its earlier drain again. So the stage requests a reboot of a node that nobody drained
		// since its release, unlike drainOf of fault-remediation. The TTL controller deletes a released Incident, so
		// the bug needs a failure before that delete.
		PIt("does not count the drain of an earlier quarantine of the Incident", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)

			// The failure is resolved before the remediation, and the quarantine stage releases the node.
			resolveAll(ctx, name)
			catchUp(ctx, name)
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonSkipped))
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)

			// A new failure quarantines the node again, on the Incident that keeps the drain of the earlier failure.
			setEntries(ctx, name, nodeFailure(name, reboot))
			quarantine(ctx, name)
			catchUp(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
		})
	})

	Context("the decision", func() {
		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreRemediation_DrainedFault_RunsPendingRunningSucceeded
		It("is recorded in one pass, the RemediationRequest is created in the next, and its success ends the remediation",
			func(ctx SpecContext) {
				r, ruleSet := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				beforeDecision := time.Now().Truncate(time.Second)

				pass(ctx, r, name)

				// The decision is the section with the condition InProgress. Its start is the time of the decision.
				incident := getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(beCondition(metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, stage.RequestName(name), "REBOOT"),
					HaveField("ObservedGeneration", incident.Generation)), "the decision records InProgress")
				decision := incident.Status.Remediation
				Expect(decision).NotTo(BeNil())
				Expect(decision.StartTime).NotTo(BeNil())
				Expect(decision.StartTime.Time).To(BeTemporally(">=", beforeDecision))
				Expect(decision).To(Equal(&v1alpha1.RemediationStatus{
					RuleSet:            ruleSet,
					Action:             reboot,
					Target:             new(nodeSelector(name)),
					Request:            stage.RequestName(name),
					StartTime:          decision.StartTime,
					ObservedGeneration: incident.Generation,
				}))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil(), "the decision pass creates no request")

				pass(ctx, r, name)

				request := remediationRequest(ctx, stage.RequestName(name))
				Expect(request).NotTo(BeNil())
				Expect(request.Spec.ImpactSelector).To(Equal(nodeSelector(name)))
				Expect(request.Spec.RecoveryAction).To(Equal(reboot))
				Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

				incident = getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, request.Name, "REBOOT"))
				Expect(incident.Status.Remediation).To(Equal(decision), "step 4 keeps the decision and its start time")
				Expect(decision.StartTime.Time).NotTo(BeTemporally(">", request.CreationTimestamp.Time))

				remediationSucceeded(ctx, request.Name)
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"Remediated with REBOOT by the RemediationRequest "+request.Name))
				Expect(requestsOf(ctx, name)).To(HaveLen(1))
			})

		DescribeTable("requests the action of the recovery ladder as it is",
			func(ctx SpecContext, action string) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
					return []v1alpha1.IncidentEntry{nodeFailure(node, action)}
				})

				request := startedRemediation(ctx, r, name)

				Expect(request.Spec.RecoveryAction).To(Equal(action))
				Expect(getIncident(ctx, name).Status.Remediation.Action).To(Equal(action))
			},
			// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestCustomAction_E2E
			Entry("a custom action", "REPLACE_DISK"),
			// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestRecordRemediationDecision/records the custom action of a CUSTOM event
			Entry("another custom action", "EXTERNAL_REPAIR"),
			// The action NONE is not special: a remediation plugin that does not perform it refuses the request.
			Entry("the action NONE", "NONE"),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_TaintOnlyQuarantine_CreatesTheRequest
		It("remediates a node that the quarantine only taints", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Taints: []v1alpha1.AppliedTaint{{
				Key: "example.com/failed", Effect: corev1.TaintEffectNoSchedule,
			}}}, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			drain(ctx, name)

			startedRemediation(ctx, r, name)
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_UndrainedOrHealthy_NeverCreatesARequest/a drained fault whose recommended action is NONE
		// The incident service refuses a CRITICAL or WARNING report with no action. Thus only a direct write of the
		// spec gives such a failure. The condition shows the cause, and each pass fails, with no request.
		It("fails, and fails each pass with no request, when no open failure starts its recovery ladder with an action",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
					return []v1alpha1.IncidentEntry{nodeFailure(node, "")}
				})

				_, err := reconcileOnce(ctx, r, name)
				Expect(err).To(MatchError(ContainSubstring(
					"no open failure of node " + name + " starts its recovery ladder with an action")))

				incident := getIncident(ctx, name)
				Expect(incident.Status.Remediation).To(BeNil())
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
					"No open failure of the node starts its recovery ladder with an action: report a failure that "+
						"needs no remediation as INFO, or turn the remediation off in the policy"))

				_, err = reconcileOnce(ctx, r, name)
				Expect(err).To(HaveOccurred())
				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(incident.ResourceVersion),
					"a pass that fails again writes nothing")
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
			})

		// A policy that stops the remediation writes nothing, also for a failure with no action.
		It("writes nothing for a failure with no action when the policy stops the remediation", func(ctx SpecContext) {
			policies, _ := loadPolicies(ctx, stopRule("hold", matchAll()))
			r := newReconciler(policies)
			name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{nodeFailure(node, "")}
			})
			before := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestHandleRemediationEvent_PartialDrainDoesNotCoverAction_RetriesWithoutCR/action on the full node
		// NVSentinel retries an action that the drain does not cover. Here the scope of the drain covers each action of
		// the remediation (stage.DrainScope): a recovery of a GPU that starts with a reboot gets a drain of the whole
		// node. Thus the stage trusts a drain of the generation, checks no scope, and requests the first step.
		DescribeTable("requests the first step after a drain of the generation, with no check of the scope",
			func(ctx SpecContext, failure v1alpha1.IncidentEntry, devices []v1alpha1.EntitySelector,
				target func(node string) v1alpha1.EntitySelector, action string) {
				r, _ := remediating(ctx)
				name := uniqueName("node")
				createNode(ctx, name, nil)
				createIncident(ctx, name, failure)
				quarantine(ctx, name)
				drain(ctx, name, devices...)

				request := startedRemediation(ctx, r, name)

				Expect(request.Spec.ImpactSelector).To(Equal(target(name)))
				Expect(request.Spec.RecoveryAction).To(Equal(action))
			},
			Entry("a reboot of the node after the drain of the whole node",
				gpuFailure("GPU-1", v1alpha1.ScopeNode, reboot), []v1alpha1.EntitySelector(nil), nodeSelector, reboot),
			// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestHandleRemediationEvent_PartialDrainDoesNotCoverAction_RetriesWithoutCR/scoped action on another GPU
			Entry("a reset of a GPU after the drain of the GPU", gpuFailure("GPU-2", v1alpha1.ScopeDevice, reset),
				[]v1alpha1.EntitySelector{gpu("GPU-2")}, func(string) v1alpha1.EntitySelector { return gpu("GPU-2") },
				reset),
		)

		// A failure of another GPU after a drain needs a drain of that GPU. While the condition Drained does not have
		// the new generation, the stage waits. Then it requests the reset.
		// BUG: next iteration: drain escalation and multiple faults. The top rule over the open failures decides. The
		// stop rule of GPU-1 then also stops the reset of GPU-2, and the stage writes nothing.
		PIt("waits while the condition Drained does not have the generation of a change of the spec, then requests "+
			"the action on the new device", func(ctx SpecContext) {
			policies, _ := loadPolicies(ctx,
				withPriority(stopRule("hold-gpu-1", incidentMatch("incident.message.contains('GPU-1')")), 10),
				remediateRule("all", matchAll()))
			r := newReconciler(policies)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset))
			quarantine(ctx, name)
			drain(ctx, name, gpu("GPU-1"))
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(BeNil(), "a stop writes nothing")

			setEntries(ctx, name, gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset),
				gpuFailure("GPU-2", v1alpha1.ScopeDevice, reset))
			waiting := getIncident(ctx, name)

			for range 2 {
				pass(ctx, r, name)
			}

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the stage waits")
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

			// The drain stage widens the drain to GPU-2, and records Succeeded with the new generation.
			drain(ctx, name, gpu("GPU-1"), gpu("GPU-2"))

			request := startedRemediation(ctx, r, name)
			Expect(request.Spec.ImpactSelector).To(Equal(gpu("GPU-2")))
			Expect(request.Spec.RecoveryAction).To(Equal(reset))
			Expect(remediatedOf(ctx, name)).To(HaveField("ObservedGeneration", waiting.Generation))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestHandleRemediationEvent_PartialDrainDoesNotCoverAction_ConfigFixCreatesCR
		// A change of the failure takes the place of the fix of the configuration. A stop records nothing, so the
		// failure gets a decision at a newer generation.
		It("decides when the failure changes after a stop", func(ctx SpecContext) {
			policies, _ := loadPolicies(ctx,
				withPriority(stopRule("hold-xid-13", incidentMatch("incident.message.contains('xid 13')")), 10),
				remediateRule("all", matchAll()))
			r := newReconciler(policies)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			held := gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset)
			held.Message = "xid 13"
			createIncident(ctx, name, held)
			quarantine(ctx, name)
			drain(ctx, name, gpu("GPU-1"))
			before := getIncident(ctx, name)

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "a stop writes nothing")

			setEntries(ctx, name, gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset))
			catchUp(ctx, name)

			request := startedRemediation(ctx, r, name)
			Expect(request.Spec.ImpactSelector).To(Equal(gpu("GPU-1")))
			Expect(request.Spec.RecoveryAction).To(Equal(reset))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_PartialDrainOtherAction_NeverReboots
		// A partial drain never comes with a reboot: the failures with a reboot need a drain of the whole node. Thus
		// the stage reboots a node only after a drain of the whole node, and checks no scope itself.
		It("reboots a node only after a drain of the whole node", func(ctx SpecContext) {
			r, ruleSet := remediating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			failures := []v1alpha1.IncidentEntry{gpuFailure("GPU-1", v1alpha1.ScopeNode, reboot),
				gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset)}
			createIncident(ctx, name, failures...)

			_, full, err := stage.DrainScope(failures)
			Expect(err).NotTo(HaveOccurred())
			Expect(full).To(BeTrue(), "a recovery that starts with a reboot needs the whole node")

			quarantine(ctx, name)
			drain(ctx, name)

			request := startedRemediation(ctx, r, name)

			Expect(request.Spec.ImpactSelector).To(Equal(nodeSelector(name)))
			Expect(request.Spec.RecoveryAction).To(Equal(reboot))
			Expect(getIncident(ctx, name).Status.Remediation).To(HaveField("RuleSet", ruleSet))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_MatchStopsRemediation
		// The pipeline stops at the remediation: the stage writes no condition and no section.
		It("writes nothing, and never a request, when the rule turns the remediation off", func(ctx SpecContext) {
			policies, _ := loadPolicies(ctx, stopRule("remediation-off", remediationOff()))
			r := newReconciler(policies)
			name := uniqueName("node")
			createNode(ctx, name, map[string]string{"example.com/remediation": "off"})
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)

			expectNoWrite(ctx, r, name)
			expectNoWrite(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(BeNil())
			Expect(incident.Status.Remediation).To(BeNil())
		})

		// NVSentinel remediates each fault that no stop rule set matches. The prototype needs a rule that remediates.
		DescribeTable("remediates a node that a stop rule does not match only when another rule matches it",
			func(ctx SpecContext, withRule bool) {
				rules := []v1alpha1.PipelineRule{withPriority(stopRule("remediation-off", remediationOff()), 10)}
				if withRule {
					rules = append(rules, remediateRule("all", matchAll()))
				}

				policies, _ := loadPolicies(ctx, rules...)
				r := newReconciler(policies)
				name := uniqueName("node")
				createNode(ctx, name, map[string]string{"test": "label"})
				createIncident(ctx, name, rebootFailure(name)...)
				quarantine(ctx, name)
				drain(ctx, name)

				if withRule {
					startedRemediation(ctx, r, name)

					return
				}

				// With no rule that matches, the policy stops the remediation: the stage writes nothing.
				expectNoWrite(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_NoMatchRemediates
			Entry("with no other rule, it is not remediated", false),
			// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_NoMatchRemediates
			Entry("with a rule that remediates it, it is remediated", true),
		)

		// A rule with no remediation section is a disabled rule set of NVSentinel for this stage.
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/DisabledRuleSet_IsSkipped
		It("remediates with the next rule when the rule with the highest priority has no remediation section",
			func(ctx SpecContext) {
				revalidateOnly := v1alpha1.PipelineRule{Name: "revalidate-only", Priority: 100, Match: matchAll(),
					Revalidation: &v1alpha1.RevalidationSection{Enabled: false}}
				policies, policy := loadPolicies(ctx, revalidateOnly, remediateRule("all", matchAll()))
				r := newReconciler(policies)
				name := drainedNode(ctx, rebootFailure)

				startedRemediation(ctx, r, name)

				Expect(getIncident(ctx, name).Status.Remediation).To(HaveField("RuleSet",
					v1alpha1.RuleSetName(policy, "all")))
			})

		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_EvaluationErrorRetries
		It("decides nothing, and fails each pass, while a rule cannot be evaluated", func(ctx SpecContext) {
			policies, policy := loadPolicies(ctx,
				stopRule("missing-label", nodeMatch("node.metadata.labels['example.com/missing'] == 'off'")),
				remediateRule("all", matchAll()))
			r := newReconciler(policies)
			name := drainedNode(ctx, rebootFailure)

			for range 2 {
				_, err := reconcileOnce(ctx, r, name)
				Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "missing-label"))))
			}

			Expect(remediatedOf(ctx, name)).To(BeNil())
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
		})

		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_StopsUnsupportedAction
		It("writes nothing, and does not fail, when a stop rule matches a failure that the stage cannot remediate",
			func(ctx SpecContext) {
				policies, _ := loadPolicies(ctx, withPriority(stopRule("remediation-off", remediationOff()), 10),
					remediateRule("all", matchAll()))
				r := newReconciler(policies)
				name := uniqueName("node")
				createNode(ctx, name, map[string]string{"example.com/remediation": "off"})
				entry := nodeFailure(name, reboot)
				entry.Impact[0].RecoveryLadder[0].Scope = v1alpha1.ScopeNodeGroup
				createIncident(ctx, name, entry)
				quarantine(ctx, name)
				drain(ctx, name)

				expectNoWrite(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(BeNil())
			})

		DescribeTable("fails the remediation, with no request, when the stage cannot request the first step",
			func(ctx SpecContext, step v1alpha1.RecoveryStep, message string) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
					entry := nodeFailure(node, step.Action)
					entry.Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{step}

					return []v1alpha1.IncidentEntry{entry}
				})

				pass(ctx, r, name)
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed, message))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPerformRemediationWithUnsupportedAction
			Entry("a step at the scope of a node group",
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNodeGroup, Action: reboot}, "starts with the scope NODE_GROUP"),
			// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPerformRemediationWithUnsupportedAction
			// BUG: an action that a RemediationRequest cannot carry keeps the decided remediation with no condition forever.
			// RecoveryStep.Action has no MaxLength, RemediationRequestSpec.RecoveryAction has a MaxLength of 64, and
			// advancePending returns the Invalid error of the create at each pass. NVSentinel fails such an action with
			// no maintenance CR. A fix: a MaxLength of 64 on RecoveryStep.Action, or decided gives Failed for a longer
			// action.
			PEntry("an action longer than a RemediationRequest takes",
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: strings.Repeat("A", 65)}, ""),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestShouldSkipEvent/Skip CONTACT_SUPPORT action
		// The prototype has no list of supported actions: the remediation plugin refuses an action that it does not
		// support.
		It("fails the remediation when the remediation plugin refuses the action", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{nodeFailure(node, "CONTACT_SUPPORT")}
			})
			request := startedRemediation(ctx, r, name)

			reportRemediation(ctx, request.Name, requestCondition(v1alpha1.ConditionAccepted, metav1.ConditionFalse,
				"Unsupported", "No remediation plugin performs CONTACT_SUPPORT"))
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The RemediationRequest "+request.Name+" was refused: No remediation plugin performs CONTACT_SUPPORT"))
		})

		// NVSentinel: fault-remediation/pkg/remediation/remediation_test.go: TestCreateRebootNodeResource/Node does not exist, returns error
		It("records nothing, and creates no request, while the Node does not exist", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := uniqueName("node")
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)

			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(BeNil())
			Expect(incident.Status.Remediation).To(BeNil(), "no decision")
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

			createNode(ctx, name, nil)

			decideOnce(ctx, r, name)
		})

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestTrySkipEvent_LiveNodeReadFails_ReturnsErrorWithoutFinalizingEvent
		It("records nothing, and fails the pass, when it cannot read the Node", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			r.nodes = refusedClient()

			_, err := reconcileOnce(ctx, r, name)

			Expect(apierrors.IsForbidden(err)).To(BeTrue())
			Expect(err).To(MatchError(ContainSubstring("failed to read node " + name + " from the API")))
			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(BeNil())
			Expect(incident.Status.Remediation).To(BeNil(), "no decision")
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

			r.nodes = env.Client

			decideOnce(ctx, r, name)
		})

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestRecordRemediationDecision_WriteError_StopsRemediation
		It("creates no request when it cannot record the decision", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			stageClient := r.client
			r.client = refusedWritesClient()

			_, err := reconcileOnce(ctx, r, name)

			Expect(apierrors.IsForbidden(err)).To(BeTrue())
			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(BeNil())
			Expect(incident.Status.Remediation).To(BeNil(), "no decision")
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

			r.client = stageClient

			decideOnce(ctx, r, name)
			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil(), "the request comes in the pass after")
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_stop_test.go: TestStopCandidate_Records_KeepTheirDecision/own record
		It("keeps a recorded decision after a restart with a stop rule that matches the failure", func(ctx SpecContext) {
			policy := uniqueName("policy")
			remediate := withParameters(remediateRule("remediate", matchAll()), map[string]string{"mode": "soft"})
			r := newReconciler(loadPoliciesNamed(ctx, policy, remediate))
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)

			restarted := newReconciler(loadPoliciesNamed(ctx, policy,
				withPriority(stopRule("hold", matchAll()), 100), remediate))
			pass(ctx, restarted, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
			request := remediationRequest(ctx, stage.RequestName(name))
			Expect(request).NotTo(BeNil())
			Expect(request.Spec.Parameters).To(Equal(map[string]string{"mode": "soft"}))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_RecordedDecisionIsKept/recorded stop without rule sets
		// fault-remediation keeps a recorded stop. Here a stop records nothing, so the rules of the next start of the
		// controller decide.
		It("records no stop, so a restart with a rule that remediates decides the remediation", func(ctx SpecContext) {
			policy := uniqueName("policy")
			r := newReconciler(loadPoliciesNamed(ctx, policy, stopRule("hold", matchAll())))
			name := drainedNode(ctx, rebootFailure)
			expectNoWrite(ctx, r, name)

			restarted := newReconciler(loadPoliciesNamed(ctx, policy, remediateRule("all", matchAll())))

			decideOnce(ctx, restarted, name)
		})
	})

	Context("a Pending remediation", func() {
		DescribeTable("gets exactly one request after a crash around the create of its request",
			func(ctx SpecContext, createLanded bool) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)
				decision := getIncident(ctx, name).Status.Remediation

				if createLanded {
					_, err := requests.NewClient(env.Client, env.Client, env.Scheme).Create(ctx, getIncident(ctx, name),
						stage.RequestName(name), nodeSelector(name), reboot, nil)
					Expect(err).NotTo(HaveOccurred())
				}

				restarted := newReconciler(r.policies)
				pass(ctx, restarted, name)

				incident := getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
					v1alpha1.ReasonInProgress))
				controlled := requestsOf(ctx, name)
				Expect(controlled).To(HaveLen(1))
				Expect(controlled[0].Name).To(Equal(stage.RequestName(name)))
				// The start of the remediation is the time of the decision, which the crash does not change.
				Expect(incident.Status.Remediation).To(Equal(decision))
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_CrashAroundTheCreate_CreatesOneRequest/before the create of the maintenance CR reaches the API server
			Entry("before the create reached the API server", false),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_CrashAroundTheCreate_CreatesOneRequest/after the create of the maintenance CR, before the Running write
			Entry("after the create, before the write of InProgress", true),
		)

		DescribeTable("waits, and keeps the request, while a request of another target holds its name",
			func(ctx SpecContext, ownedByIncident bool) {
				r, _ := remediating(ctx)
				name := uniqueName("node")
				createNode(ctx, name, nil)
				incident := createIncident(ctx, name, gpuFailure("GPU-A", v1alpha1.ScopeDevice, reset))
				quarantine(ctx, name)
				drain(ctx, name, gpu("GPU-A"))
				decideOnce(ctx, r, name)
				decision := getIncident(ctx, name).Status.Remediation

				var owner *v1alpha1.Incident
				if ownedByIncident {
					owner = incident
				}

				holder := createRemediationRequest(ctx, stage.RequestName(name), gpu("GPU-B"), reset, owner)

				decided := remediatedOf(ctx, name)

				for range 2 {
					// The format: the collision fails the pass, and the rate limiter retries it, in place of a 30 s requeue.
					expectCollision(ctx, r, name)
					// The remediation stays decided: its section, and the condition InProgress of the decision.
					current := getIncident(ctx, name)
					Expect(conditionOf(current, v1alpha1.ConditionRemediated)).To(Equal(decided))
					Expect(current.Status.Remediation).To(Equal(decision))
				}

				kept := remediationRequest(ctx, holder.Name)
				Expect(kept.UID).To(Equal(holder.UID))
				Expect(kept.Spec).To(Equal(holder.Spec))

				Expect(env.Client.Delete(ctx, holder)).To(Succeed())
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
				Expect(remediationRequest(ctx, stage.RequestName(name)).Spec.ImpactSelector).To(Equal(gpu("GPU-A")))
			},
			// NVSentinel: fault-remediation/pkg/reconciler/cr_name_collision_e2e_test.go: TestReconcile_ReplayWithLegacyCRForAnotherGPU_WaitsWithoutUsingAttempts
			Entry("a request that no object controls", false),
			// NVSentinel: fault-remediation/pkg/reconciler/cr_name_collision_e2e_test.go: TestReconcile_ReplayWithLegacyCRForAnotherGPU_WaitsWithoutUsingAttempts
			// fault-remediation reuses a maintenance CR only for the same target (createOrReuseMaintenanceCR,
			// ErrMaintenanceCRTargetMismatch). So the stage adopts only a request with the target and the action of
			// the decision, and else waits as for a collision.
			Entry("a request of the Incident for another target", true),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestRunLogCollectorAndRemediate_UnverifiedCollision_LeavesEventUnresolved
		// BUG: the format creates the request with a server-side apply, after a read of its name (ApplyControlled). A
		// reader that never shows the holder reads the name as free, and the apply adopts a holder with no
		// controller and the same spec. A create refuses any holder. Needed: an apply that only creates.
		PIt("waits, and records nothing, when it cannot verify the request that holds its name", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)
			holder := createRemediationRequest(ctx, stage.RequestName(name), nodeSelector(name), reboot, nil)
			pending := remediatedOf(ctx, name)

			blind := blindToRequests()
			c, err := client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: blind}})
			Expect(err).NotTo(HaveOccurred())
			r.requests = requests.NewClient(c, blind, env.Scheme)

			Expect(pass(ctx, r, name)).To(waitRequeueResult())

			Expect(remediatedOf(ctx, name)).To(Equal(pending))
			Expect(remediationRequest(ctx, holder.Name).UID).To(Equal(holder.UID))
		})

		DescribeTable("stays Pending, and fails the pass, while the API server refuses its request",
			func(ctx SpecContext, refuse func() *requests.Client) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)
				pending := remediatedOf(ctx, name)
				working := r.requests
				r.requests = refuse()

				_, err := reconcileOnce(ctx, r, name)

				Expect(apierrors.IsForbidden(err)).To(BeTrue())
				Expect(remediatedOf(ctx, name)).To(Equal(pending))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

				r.requests = working
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
				Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_StaleViewOrFailedReadAtTheCreate_NeverCreatesTheRequest/the read of the maintenance CR fails
			Entry("its read", func() *requests.Client {
				return requests.NewClient(refusedClient(), refusedClient(), env.Scheme)
			}),
			// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPerformRemediationWithFailure
			Entry("its create", func() *requests.Client {
				return requests.NewClient(refusedWritesClient(), env.Client, env.Scheme)
			}),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestRecordRemediationDecision/keeps a recorded decision that differs from the action of the event
		It("fails with no request when no open failure starts its recovery ladder with the recorded action any more",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)

				setEntries(ctx, name, nodeFailure(name, "RESTART_VM"))
				catchUp(ctx, name)
				pass(ctx, r, name)

				incident := getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
					v1alpha1.ReasonFailed, "No open failure of the node starts its recovery ladder with REBOOT any more"))
				Expect(incident.Status.Remediation.Action).To(Equal(reboot))
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
			})

		// The next pass writes nothing: the stage waits until the condition Drained has the new generation.
		DescribeTable("acts on the Incident of the pass when the Incident changes during the pass, and writes nothing "+
			"in the next pass",
			func(ctx SpecContext, change func(ctx context.Context, name string)) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)
				stale := readCachedIncident(ctx, name)

				change(ctx, name)
				synced(ctx, name)

				// The format: step 1 checks the Incident of the pass, and the pass reads it no more before the create.
				_, err := runPass(ctx, r, stale)
				Expect(err).NotTo(HaveOccurred())

				Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
				running := getIncident(ctx, name)

				pass(ctx, r, name)

				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion), "no write")
				Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_FaultClearedDuringTheNodeRead_CreatesNoRequest
			// NVSentinel records Failed, with no fault-quarantine in the test. The prototype follows the request that the
			// pass created, until it ends.
			Entry("the failure is resolved", func(ctx context.Context, name string) {
				resolveAll(ctx, name)
			}),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreRemediation_CancelDuringThePass_CreatesNoRequest
		// fault-remediation creates no request after a cancel during the pass. Here an uncordon does not end the
		// quarantine, so the stage creates the request.
		It("creates the request when someone uncordons the node during the pass", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)
			stale := readCachedIncident(ctx, name)

			uncordon(ctx, name)
			synced(ctx, name)

			_, err := runPass(ctx, r, stale)
			Expect(err).NotTo(HaveOccurred())

			Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		})

		DescribeTable("creates no request for an Incident that is being deleted",
			func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string), duringThePass bool) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				prepare(ctx, r, name)
				before := remediatedOf(ctx, name)
				stale := readCachedIncident(ctx, name)

				markDeleted(ctx, name)
				synced(ctx, name)

				if duringThePass {
					_, err := runPass(ctx, r, stale)
					Expect(err).NotTo(HaveOccurred())
					// The format: step 1 checks the Incident of the pass, so a pass that read it before the deletion creates.
					Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())

					return
				}

				pass(ctx, r, name)

				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
				Expect(remediatedOf(ctx, name)).To(Equal(before))
			},
			Entry("the first request of a Pending remediation", decideOnce, false),
			Entry("the first request, when the deletion comes during the pass", decideOnce, true),
			Entry("a request that is gone", func(ctx context.Context, r *Reconciler, name string) {
				Expect(env.Client.Delete(ctx, startedRemediation(ctx, r, name))).To(Succeed())
			}, false),
		)

		It("stops its passes for the name of its request when someone deletes the Incident", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)
			holder := createRemediationRequest(ctx, stage.RequestName(name), nodeSelector(name), reboot, nil)
			// The format: the collision fails the pass, and the rate limiter retries it, in place of a 30 s requeue.
			expectCollision(ctx, r, name)
			pending := remediatedOf(ctx, name)

			markDeleted(ctx, name)

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(remediatedOf(ctx, name)).To(Equal(pending))
			Expect(remediationRequest(ctx, holder.Name).UID).To(Equal(holder.UID))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_FaultClearsDuringPending_NeverCreatesTheRequest
		// NVSentinel records Failed, with no fault-quarantine in the test. Here the decision starts the work of the
		// stage, and the resolution does not stop it: the stage creates the request, and records its end.
		It("creates its request, and records its end, when every failure is resolved after the decision",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)
				decision := getIncident(ctx, name).Status.Remediation

				resolveAll(ctx, name)
				catchUp(ctx, name)
				pass(ctx, r, name)

				running := getIncident(ctx, name)
				Expect(conditionOf(running, v1alpha1.ConditionRemediated)).To(And(
					beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
						"Waiting for the RemediationRequest "+stage.RequestName(name)),
					HaveField("ObservedGeneration", running.Generation)))
				Expect(running.Status.Remediation).To(Equal(decision))
				request := remediationRequest(ctx, stage.RequestName(name))
				Expect(request).NotTo(BeNil())

				remediationSucceeded(ctx, request.Name)
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
				Expect(requestsOf(ctx, name)).To(HaveLen(1))
			})

		DescribeTable("starts no second remediation for a failure that opens while it runs",
			func(ctx SpecContext, inProgress bool, later func(node string) v1alpha1.IncidentEntry) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)

				if inProgress {
					pass(ctx, r, name)
				}

				setEntries(ctx, name, append(rebootFailure(name), later(name))...)
				catchUp(ctx, name)
				pass(ctx, r, name)

				incident := getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
					v1alpha1.ReasonInProgress))
				Expect(incident.Status.Remediation).To(And(HaveField("Action", reboot),
					HaveField("Target", new(nodeSelector(name)))))
				Expect(requestsOf(ctx, name)).To(HaveLen(1))

				remediationSucceeded(ctx, stage.RequestName(name))
				pass(ctx, r, name)
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
				Expect(requestsOf(ctx, name)).To(HaveLen(1))
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestBlocks_Records_PendingOrRunningOfTheGroupOrASupersedingGroup/Pending record of the group
			Entry("a Pending remediation, and another failure of the node", false, func(node string) v1alpha1.IncidentEntry {
				return degradedNode(node, reboot)
			}),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestBlocks_Records_PendingOrRunningOfTheGroupOrASupersedingGroup/Running record of the group
			Entry("a remediation in progress, and another failure of the node", true, func(node string) v1alpha1.IncidentEntry {
				return degradedNode(node, reboot)
			}),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestBlocks_Records_PendingOrRunningOfTheGroupOrASupersedingGroup/Running reboot and a reset
			Entry("a reboot in progress, and the failure of a GPU", true, func(string) v1alpha1.IncidentEntry {
				return gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset)
			}),
		)

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_stop_test.go: TestNodeStoreRemediation_StopRuleSets_StopAFaultThatTakesThePlaceOfARecord
		// BUG: a failure that takes the place of the decided one skips the stop rules. advancePending creates the
		// request when any open failure needs the action on the target (evaluator.NeedsAction), and runs no rule for
		// that failure. qualifyingFault of fault-remediation runs the stop rule sets for such a fault, and waits on an
		// evaluation error. A fix: advancePending runs the rules for the new failure, and fails or waits when a rule
		// stops it or has an error.
		DescribeTable("runs the stop rules for a failure that takes the place of the decided one",
			func(ctx SpecContext, hold v1alpha1.Match) {
				policies, _ := loadPolicies(ctx, remediateRule("remediate-79", incidentMatch("incident.message.contains('79')")),
					stopRule("hold-95", hold))
				r := newReconciler(policies)
				name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
					entry := nodeFailure(node, reboot)
					entry.Message = "xid 79"

					return []v1alpha1.IncidentEntry{entry}
				})
				decideOnce(ctx, r, name)

				decidedFailure := nodeFailure(name, reboot)
				decidedFailure.Message = "xid 79"
				substitute := nodeFailure(name, reboot)
				substitute.Message = "xid 95"
				setEntries(ctx, name, resolved(decidedFailure), substitute)

				_, _ = reconcileOnce(ctx, r, name)

				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
				Expect(remediatedOf(ctx, name)).NotTo(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
			},
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_stop_test.go: TestNodeStoreRemediation_StopRuleSets_StopAFaultThatTakesThePlaceOfARecord
			PEntry("a stop rule matches it", incidentMatch("incident.message.contains('95')")),
			// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute/own fault cleared, and the stop rule sets cannot be evaluated for that fault
			PEntry("a stop rule cannot be evaluated for it",
				nodeMatch("node.metadata.labels['example.com/missing'] == 'off'")),
		)
	})

	Context("a remediation in progress", func() {
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestCRBasedDeduplication/CRInProgress_WaitsForTerminalState
		It("waits for a request in progress, with no requeue and no write", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			reportRemediation(ctx, request.Name, requestCondition(v1alpha1.ConditionAccepted, metav1.ConditionTrue,
				"Accepted", "Rebooting the node"))
			before := getIncident(ctx, name)

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))

			after := getIncident(ctx, name)
			Expect(after.ResourceVersion).To(Equal(before.ResourceVersion))
			Expect(conditionOf(after, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress))
		})

		// Step 5 writes the condition when its status, its reason or its message changes, and when the Incident has a
		// new generation. Then the revalidation stage goes on.
		It("writes the condition when it changes, and once for each new generation", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			inProgress := remediatedOf(ctx, name)

			// The Incident gets a new generation, and the request is gone. Step 4 creates the request again, and
			// returns InProgress with the same message. Step 5 records it with the new generation.
			setEntries(ctx, name, append(rebootFailure(name), degradedNode(name, reboot))...)
			Expect(env.Client.Delete(ctx, request)).To(Succeed())
			catchUp(ctx, name)
			changed := getIncident(ctx, name)

			pass(ctx, r, name)

			again := remediationRequest(ctx, request.Name)
			Expect(again).NotTo(BeNil())
			Expect(again.UID).NotTo(Equal(request.UID))
			incident := getIncident(ctx, name)
			Expect(incident.ResourceVersion).NotTo(Equal(changed.ResourceVersion), "one write")
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(
				HaveField("Reason", inProgress.Reason), HaveField("Message", inProgress.Message),
				HaveField("LastTransitionTime", inProgress.LastTransitionTime),
				HaveField("ObservedGeneration", incident.Generation)))
			Expect(inProgress.ObservedGeneration).To(BeNumerically("<", incident.Generation))

			bumped := incident.ResourceVersion

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(bumped), "no second write for the generation")

			// The request ends: the status and the reason change, so step 5 writes the condition.
			remediationSucceeded(ctx, again.Name)
			pass(ctx, r, name)

			incident = getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(
				beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded),
				HaveField("ObservedGeneration", incident.Generation)))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestCRBasedDeduplication_Integration/FailedCR_CleansAnnotationAndAllowsRetry
		// The stage runs only the first step of the recovery ladder yet. NVSentinel creates another maintenance CR for a
		// later event.
		It("fails when its request fails, and requests nothing more while the failures stay open", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)

			reportRemediation(ctx, request.Name,
				requestCondition(v1alpha1.ConditionAccepted, metav1.ConditionTrue, "Accepted", "Rebooting the node"),
				requestCondition(v1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Failed", "The BMC did not answer"))
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
				"The RemediationRequest "+request.Name+" failed: The BMC did not answer"))

			setEntries(ctx, name, append(rebootFailure(name), degradedNode(name, reboot))...)
			catchUp(ctx, name)
			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreRemediation_RequestDeleted_FailsAndWaitsForARewrite
		// fault-remediation fails the remediation. Here the open failure still needs the remediation, so the stage
		// creates the request again.
		It("creates its request again when the request is gone, and follows the new request", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			running := remediatedOf(ctx, name)
			decision := getIncident(ctx, name).Status.Remediation

			Expect(env.Client.Delete(ctx, request)).To(Succeed())
			pass(ctx, r, name)

			again := remediationRequest(ctx, request.Name)
			Expect(again).NotTo(BeNil())
			Expect(again.UID).NotTo(Equal(request.UID))
			Expect(again.Spec).To(Equal(request.Spec))
			incident := getIncident(ctx, name)
			Expect(metav1.IsControlledBy(again, incident)).To(BeTrue())
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(Equal(running))
			// Step 4 does not change the decision: the start of the remediation stays the time of the decision.
			Expect(incident.Status.Remediation).To(Equal(decision))

			remediationSucceeded(ctx, again.Name)
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"by the RemediationRequest "+again.Name))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// The decision of the stage stands after the resolution: the request runs to its end, also after its deletion.
		It("creates its request again when the request is gone after the failures are resolved, and records its end",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				request := startedRemediation(ctx, r, name)
				running := remediatedOf(ctx, name)

				Expect(env.Client.Delete(ctx, request)).To(Succeed())
				resolveAll(ctx, name)
				catchUp(ctx, name)
				pass(ctx, r, name)

				again := remediationRequest(ctx, request.Name)
				Expect(again).NotTo(BeNil())
				Expect(again.UID).NotTo(Equal(request.UID))
				Expect(again.Spec).To(Equal(request.Spec))
				Expect(remediatedOf(ctx, name)).To(And(HaveField("Reason", running.Reason),
					HaveField("Message", running.Message), HaveField("LastTransitionTime", running.LastTransitionTime),
					HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))

				remediationSucceeded(ctx, again.Name)
				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"by the RemediationRequest "+again.Name))
				Expect(requestsOf(ctx, name)).To(HaveLen(1))
			})

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestCRBasedDeduplication/CRSucceeded_FutureSession_AllowsRemediation
		// A remediation that ended is final for the Incident. NVSentinel creates a maintenance CR for a later event.
		It("keeps a remediation that succeeded, with no request for a later failure", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			remediationSucceeded(ctx, request.Name)
			pass(ctx, r, name)
			succeeded := remediatedOf(ctx, name)
			Expect(succeeded).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))

			setEntries(ctx, name, append(rebootFailure(name), degradedNode(name, "RESTART_VM"))...)
			catchUp(ctx, name)
			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(And(HaveField("Reason", succeeded.Reason),
				HaveField("Message", succeeded.Message), HaveField("LastTransitionTime", succeeded.LastTransitionTime),
				HaveField("ObservedGeneration", getIncident(ctx, name).Generation)))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_never_test.go: TestNodeStoreRemediation_RequestReadsFail_NeverEndsTheRecord
		It("stays InProgress while its request cannot be read, and follows it again when it can", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			working := r.requests
			r.requests = requests.NewClient(refusedClient(), refusedClient(), env.Scheme)

			_, err := reconcileOnce(ctx, r, name)
			Expect(apierrors.IsForbidden(err)).To(BeTrue())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

			remediationSucceeded(ctx, request.Name)

			_, err = reconcileOnce(ctx, r, name)
			Expect(apierrors.IsForbidden(err)).To(BeTrue())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))

			r.requests = working
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestPartialRecoverySkipsRecomputeWhenLabelNotTerminal
		It("is left alone when one of the failures is resolved", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{nodeFailure(node, reboot), degradedNode(node, reboot)}
			})
			startedRemediation(ctx, r, name)
			before := remediatedOf(ctx, name)

			setEntries(ctx, name, nodeFailure(name, reboot), resolved(degradedNode(name, reboot)))
			catchUp(ctx, name)

			Expect(pass(ctx, r, name)).To(Equal(reconcile.Result{}))
			Expect(remediatedOf(ctx, name)).To(And(HaveField("Reason", before.Reason),
				HaveField("Message", before.Message), HaveField("LastTransitionTime", before.LastTransitionTime)))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreRemediation_RunningReboot_BlocksAndCoversTheReset/reset faults before and after the RebootNode
		// After the reboot, NVSentinel also resets the GPU of the later failure.
		It("decides the reboot of a failed node over the reset of a GPU, and requests nothing else", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, func(node string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset), nodeFailure(node, reboot)}
			})
			request := startedRemediation(ctx, r, name)
			Expect(request.Spec.RecoveryAction).To(Equal(reboot))
			Expect(request.Spec.ImpactSelector).To(Equal(nodeSelector(name)))

			setEntries(ctx, name, gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset), nodeFailure(name, reboot),
				gpuFailure("GPU-2", v1alpha1.ScopeDevice, reset))
			catchUp(ctx, name)
			pass(ctx, r, name)
			Expect(requestsOf(ctx, name)).To(HaveLen(1))

			remediationSucceeded(ctx, request.Name)
			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// The remediation does not choose another rule when the PipelinePolicies lose the remediation section of its
		// rule. The condition shows the cause, and each pass fails, until a start of the controller reads the rule
		// again.
		It("waits, shows the cause and fails each pass while the PipelinePolicies lack the rule of its decision",
			func(ctx SpecContext) {
				policy := uniqueName("policy")
				remediate := remediateRule("remediate", matchAll())
				r := newReconciler(loadPoliciesNamed(ctx, policy, remediate))
				name := drainedNode(ctx, rebootFailure)
				decideOnce(ctx, r, name)

				restarted := newReconciler(loadPoliciesNamed(ctx, policy, remediateRule("other", matchAll())))

				_, err := reconcileOnce(ctx, restarted, name)
				Expect(err).To(MatchError(ContainSubstring(
					"the PipelinePolicies have no remediation section in the rule " +
						v1alpha1.RuleSetName(policy, "remediate"))))
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"The RemediationRequest "+stage.RequestName(name)+
						" waits: the PipelinePolicies have no remediation"))

				shown := getIncident(ctx, name).ResourceVersion
				_, err = reconcileOnce(ctx, restarted, name)
				Expect(err).To(HaveOccurred())
				Expect(getIncident(ctx, name).ResourceVersion).To(Equal(shown),
					"a pass that fails again writes nothing")
				Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())

				pass(ctx, newReconciler(loadPoliciesNamed(ctx, policy, remediate)), name)
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"Waiting for the RemediationRequest "+stage.RequestName(name)))
				Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
			})

		// The drain grew for a later failure, and the failures were resolved before the end of the wider drain. The
		// resolution does not stop the drain. The request ends, but the stage records its end only after the drain of
		// the generation: the revalidation stage then validates a drained node.
		It("records the end of its request only after the drain of the resolved failures ends", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)

			resolveAll(ctx, name)
			recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			remediationSucceeded(ctx, request.Name)
			waiting := getIncident(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion),
				"the stage waits for the drain")
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

			recordDrain(ctx, name, time.Now(), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			pass(ctx, r, name)

			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		})

		// NVSentinel: fault-remediation/pkg/crstatus/crstatus_test.go: TestGetCRState_EquivalenceGroupMarker/marker for another group
		// GetCRState of fault-remediation ignores a CR of another equivalence group. Here GetCRState takes the
		// Incident, and gives NotFound for a request that the Incident does not control. The stage then tries to create
		// the request, and the pass fails until the other object frees the name.
		It("counts a request with its name that another object controls as gone, and waits for the name",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				request := startedRemediation(ctx, r, name)
				Expect(env.Client.Delete(ctx, request)).To(Succeed())

				createRemediationRequest(ctx, request.Name, nodeSelector(name), reboot, nil)
				remediationSucceeded(ctx, request.Name)

				expectCollision(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
			})
	})

	Context("after the resolution of its failures", func() {
		// The failures were resolved before the remediation started. The rules read the resolved failures: when the
		// policy turns the remediation on, the condition is Skipped, and the revalidation stage counts it as done.
		DescribeTable("records Skipped, with no section and no request, when the failures were resolved before it",
			func(ctx SpecContext, status metav1.ConditionStatus, reason string) {
				r, _ := remediating(ctx)
				name := resolvedNode(ctx)
				recordDrain(ctx, name, time.Now(), status, reason)

				pass(ctx, r, name)

				incident := getIncident(ctx, name)
				Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(
					beCondition(metav1.ConditionFalse, v1alpha1.ReasonSkipped,
						"The failures of the node were resolved before the remediation"),
					HaveField("ObservedGeneration", incident.Generation)))
				Expect(incident.Status.Remediation).To(BeNil())

				expectNoWrite(ctx, r, name)
			},
			Entry("the drain stage skipped the drain", metav1.ConditionFalse, v1alpha1.ReasonSkipped),
			Entry("the drain ended after the resolution", metav1.ConditionTrue, v1alpha1.ReasonSucceeded),
		)

		// The pipeline stops at the remediation, also after the resolution: the quarantine holds the node until a new
		// report, the deletion of the Incident or the TTL controller.
		It("writes nothing when the failures were resolved before it and the policy stops the remediation",
			func(ctx SpecContext) {
				policies, _ := loadPolicies(ctx, stopRule("hold", matchAll()))
				r := newReconciler(policies)
				name := resolvedNode(ctx)
				recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonSkipped)

				expectNoWrite(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(BeNil())
			})

		// The failures resolve after the remediation. The quarantine stage pauses the quarantine, and the drain stage
		// records Succeeded again with the new generation. The stage then records Succeeded again with the new
		// generation, with no new request, and the revalidation stage starts.
		It("records Succeeded again for the generation of the resolution, with no new request", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			remediationSucceeded(ctx, request.Name)
			pass(ctx, r, name)
			succeeded := remediatedOf(ctx, name)
			Expect(succeeded).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))

			resolveAll(ctx, name)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionFalse,
				v1alpha1.ReasonPaused)
			resolvedIncident := getIncident(ctx, name)
			pass(ctx, r, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(resolvedIncident.ResourceVersion),
				"the stage waits for the drain stage")

			catchUp(ctx, name)
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(And(
				beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, succeeded.Message),
				HaveField("LastTransitionTime", succeeded.LastTransitionTime),
				HaveField("ObservedGeneration", incident.Generation)))
			Expect(succeeded.ObservedGeneration).To(BeNumerically("<", incident.Generation))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
			Expect(remediationRequest(ctx, request.Name).UID).To(Equal(request.UID))
		})

		// A failure that opens again gets exactly one new decision. The next passes keep the decision and its start
		// time, and the stage creates the request of the decision.
		// BUG: next iteration: drain escalation and multiple faults. The decision of the stage stands after the
		// resolution, and the section stays. The quarantine then holds the node again for the failure that opens
		// again. The stage goes on with the recorded decision, its start time and its request. The fix: decide again
		// when the decision is older than the last change of Quarantined to True, with a new request name.
		PIt("decides exactly once more when a failure opens again, and then remediates the node", func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)
			first := getIncident(ctx, name).Status.Remediation

			// The quarantine stage pauses the quarantine of the resolved Incident. The stage creates the request of
			// its decision.
			resolveAll(ctx, name)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionFalse,
				v1alpha1.ReasonPaused)
			catchUp(ctx, name)
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Waiting for the RemediationRequest "+stage.RequestName(name)))

			// The quarantine stage holds the node again for the failure that opens again.
			setEntries(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			decideOnce(ctx, r, name)
			decision := getIncident(ctx, name).Status.Remediation
			Expect(decision.ObservedGeneration).To(BeNumerically(">", first.ObservedGeneration))

			pass(ctx, r, name)

			started := getIncident(ctx, name)
			Expect(conditionOf(started, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress))
			Expect(started.Status.Remediation).To(Equal(decision), "no new decision, and no new start time")

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(started.ResourceVersion), "no write")
			Expect(requestsOf(ctx, name)).To(HaveLen(1))

			remediationSucceeded(ctx, stage.RequestName(name))
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded))
			Expect(incident.Status.Remediation).To(Equal(decision))
			Expect(requestsOf(ctx, name)).To(HaveLen(1))
		})

		// Step 3 records the new decision with the current condition. The condition of the earlier remediation stays
		// until step 4 of the next pass starts the remediation, and step 5 records InProgress.
		// BUG: next iteration: drain escalation and multiple faults. The resolution keeps the remediation in progress
		// while its request runs. When the quarantine holds the node again for a new failure, the stage goes on with
		// the recorded decision, its start time and its request. The fix: decide again when the decision is older than
		// the last change of Quarantined to True, with a new request name.
		PIt("keeps the earlier condition in the write of the new decision, until the next pass records InProgress",
			func(ctx SpecContext) {
				r, _ := remediating(ctx)
				name := drainedNode(ctx, rebootFailure)
				request := startedRemediation(ctx, r, name)
				first := getIncident(ctx, name).Status.Remediation

				// The quarantine stage pauses the quarantine of the resolved Incident.
				resolveAll(ctx, name)
				recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionFalse,
					v1alpha1.ReasonPaused)
				pass(ctx, r, name)
				earlier := remediatedOf(ctx, name)
				Expect(earlier).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"Waiting for the RemediationRequest "+request.Name))

				// The quarantine stage holds the node again for the failure that opens again.
				setEntries(ctx, name, rebootFailure(name)...)
				quarantine(ctx, name)
				pass(ctx, r, name)

				decided := getIncident(ctx, name)
				Expect(decided.Status.Remediation).To(HaveField("ObservedGeneration", decided.Generation))
				Expect(decided.Status.Remediation).NotTo(Equal(first))
				Expect(conditionOf(decided, v1alpha1.ConditionRemediated)).To(Equal(earlier))

				pass(ctx, r, name)

				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
					"Waiting for the RemediationRequest "+decided.Status.Remediation.Request))
				Expect(getIncident(ctx, name).Status.Remediation).To(Equal(decided.Status.Remediation))
			})
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestReconcileHandlesFetchResults/missing document is terminal
	It("does nothing for an Incident that does not exist", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := uniqueName("gone")

		result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})

		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(reconcile.Result{}))
		Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
	})
})
