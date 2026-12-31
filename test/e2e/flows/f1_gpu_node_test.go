//go:build e2e

package flows

import (
	"context"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The reasons of F1.
const (
	// f1Reason is the reason of the first failure, which the health check client of the node reports.
	f1Reason = "F1DeviceFellOffBus"
	// f1UnsupportedReason is the reason of the second failure, whose action no remediation plugin performs.
	f1UnsupportedReason = "F1UnsupportedFailure"
	// f1RefusedReason is the reason of the report that the apiserver refuses: the token of a pod of another node.
	f1RefusedReason = "F1PermissionDenied"
)

// The health check client of the README: a DaemonSet that reports the incident in an annotation of its node.
const (
	// f1HealthCheckAnnotation is the node annotation whose incident the client reports.
	f1HealthCheckAnnotation = "health-check-client/incident"
	// f1HealthCheckSelector selects the pods of the DaemonSet of the client.
	f1HealthCheckSelector = "app.kubernetes.io/name=health-check-client"
	// f1HealthCheckAgent is the agent of the reports of the client: namespace/name of the service account of its pod.
	f1HealthCheckAgent = sharedtypes.ReleaseNamespace + "/health-check-client"
	// f1GPUImpact is the impact of the first failure: a GPU of the node.
	f1GPUImpact = `{"scope":"DEVICE","componentKind":"` + framework.GPU + `","id":"gpu-0"}`
	// f1Failure is the annotation of the first failure: the GPU, and a recovery ladder with a reboot of the node.
	f1Failure = `{"reason":"` + f1Reason + `","status":"CRITICAL","impact":[` + f1GPUImpact + `],` +
		`"remediationLadder":[{"scope":"NODE","suggestedAction":"` + f1Reboot + `"}]}`
	// f1FailureEnd is the annotation of the end of the first failure, with the same impact.
	f1FailureEnd = `{"reason":"` + f1Reason + `","status":"RESOLVED","impact":[` + f1GPUImpact + `]}`
)

// The actions, the test and the pods of F1.
const (
	// f1Reboot is the action REBOOT, which a remediation plugin performs.
	f1Reboot = framework.DefaultAction
	// f1ContactSupport is the action CONTACT_SUPPORT, which no remediation plugin performs.
	f1ContactSupport = "CONTACT_SUPPORT"
	// f1Test is the ValidationTest after a reboot, as the simulated dcgm-diag-test of the examples.
	f1Test = "e2e-f1-dcgm-diag"
	// f1TestJob is the template of f1Test: a Job that passes at once with `/pause -v` of the pause image.
	f1TestJob = `{"apiVersion": "batch/v1", "kind": "Job", "spec": {"template": {"spec": {"containers": [` +
		`{"name": "test", "image": "` + framework.PauseImage + `", "command": ["/pause", "-v"]}]}}}}`
	// f1GPUsPerNode is the number of the GPUs that the example DRA driver publishes on each real node.
	f1GPUsPerNode = 8
	// f1WaitNamespace names the namespaces whose pods the drain waits for.
	f1WaitNamespace = "wait"
	// f1EvictNamespace names the namespaces whose pods the drain evicts.
	f1EvictNamespace = "evict"
	// f1QuarantinedEvent is the reason of the `Normal` Event of a quarantine.
	f1QuarantinedEvent = "Quarantined"
)

// f1Policies returns the PipelinePolicy of F1, and the test of a reboot.
func f1Policies() []client.Object {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f1"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{
				{
					Name:       "f1-failures",
					Match:      flowMatch("f1", f1Reason, f1UnsupportedReason),
					Quarantine: cordonAndTaint(),
					Drain: &incidentv1alpha1.DrainPolicy{
						Enabled: true,
						PodPolicies: []incidentv1alpha1.PodPolicy{
							{
								Namespaces: []string{flowNamespacePrefix("f1") + f1WaitNamespace + "-*"},
								Mode:       incidentv1alpha1.DrainModeWaitForCompletion,
							},
							{
								Namespaces: []string{flowNamespacePrefix("f1") + f1EvictNamespace + "-*"},
								Mode:       incidentv1alpha1.DrainModeEvict,
							},
						},
					},
					Remediation:  &incidentv1alpha1.RemediationPolicy{Enabled: true},
					Revalidation: &incidentv1alpha1.RevalidationPolicy{Enabled: true},
				},
				{
					Name:        "f1-reboot-test",
					Priority:    10,
					Match:       flowMatch("f1", f1Reason),
					Remediation: &incidentv1alpha1.RemediationPolicy{Enabled: true},
					Revalidation: &incidentv1alpha1.RevalidationPolicy{
						Enabled: true,
						Tests:   []incidentv1alpha1.ValidationTestReference{{Name: f1Test}},
					},
				},
			},
		},
	}

	test := &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: f1Test},
		Spec: incidentv1alpha1.ValidationTestSpec{
			Template:         &runtime.RawExtension{Raw: []byte(f1TestJob)},
			SuccessCondition: &incidentv1alpha1.ConditionMatch{Type: "Complete", Status: metav1.ConditionTrue},
			FailureCondition: &incidentv1alpha1.ConditionMatch{Type: "Failed", Status: metav1.ConditionTrue},
			Timeout:          &metav1.Duration{Duration: 5 * time.Minute},
		},
	}

	return []client.Object{policy, test}
}

// A real worker with GPUs: a failure from its health check ends with the release, and a second failure with a hold.
var _ = Describe("Flow F1: a GPU node", func() {
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can start node label watcher
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can send fatal health event
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node is cordoned
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: RebootNode CR is created and completes
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can send healthy event
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: ValidationRequest is created for the node
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node is uncordoned
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Observed NVSentinel expected state label changes
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Observed NVSentinel expected state label changes
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Can send fatal health event
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Node is cordoned
	// NVSentinel: tests/fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated
	// NVSentinel: tests/fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Remediation failed label is set
	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Node is uncordoned
	It("releases a GPU node after a reboot and a test, and holds it after a failure that no plugin repairs, until "+
		"the operator deletes the Incident",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f1", framework.Real, 1)[0]
			f1RunningHealthCheckPod(ctx, "spec.nodeName="+nodeName)

			f1Annotate(ctx, nodeName, "")
			DeferCleanup(f1Annotate, nodeName, "")

			waitNamespace := createFlowNamespace(ctx, "f1", f1WaitNamespace)
			gpuPods := f.CreateGPUPods(ctx, waitNamespace, nodeName, f1GPUsPerNode)
			f.WaitForPodsRunning(ctx, waitNamespace, gpuPods)

			states := f.RecordStates(ctx, nodeName)

			By("the health check client of the other worker cannot report for the node")

			otherPod := f1RunningHealthCheckPod(ctx, "spec.nodeName!="+nodeName)
			token, _, err := f.Incidents.PodToken(ctx, otherPod)
			Expect(err).NotTo(HaveOccurred())

			err = f.TryReportAs(ctx, token, framework.NewIncident(nodeName).WithReason(f1RefusedReason))
			Expect(status.Code(err)).To(Equal(codes.PermissionDenied), "%v", err)

			refusal := fmt.Sprintf("may report only for the node %q of its token", otherPod.Spec.NodeName)
			Expect(status.Convert(err).Message()).To(ContainSubstring(refusal))

			By("the health check client of the node reports the failure of a GPU in the annotation of the node")
			Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", nodeName)
			f1Annotate(ctx, nodeName, f1Failure)

			By("the quarantine: the cordon, the taint and the Normal Event")
			waitForQuarantine(ctx, nodeName)
			f1ExpectQuarantinePlan(ctx, nodeName)

			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			waitForEvent(ctx, incidentv1alpha1.IncidentKind, incident.UID, corev1.EventTypeNormal, f1QuarantinedEvent)
			Expect(incident.Spec.Incidents).To(
				And(
					ContainElement(And(
						HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
						HaveField("Selector", HaveValue(Equal(framework.NodeSelector(nodeName)))),
						HaveField("Impact", ConsistOf(f1NodeImpact(f1HealthCheckAgent, f1Reason, false))),
					)),
					HaveEach(Or(
						HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
						HaveField("Impact", BeEmpty()),
					)),
				),
				"the GPU impact of the client is in the NodeFailed entry, because its first step acts on the node",
			)

			By("the drain waits for the GPU pods, and drains the node after their end")

			draining := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)
			Expect(draining.Message).To(Equal("Draining the node"))

			f.ConsistentlyPodsExist(ctx, waitNamespace, gpuPods)
			Expect(f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)).
				To(HaveField("Reason", incidentv1alpha1.ReasonInProgress), "the drain waits for the GPU pods")
			f1WaitForState(ctx, nodeName, incidentv1alpha1.NodeStateDraining)

			Expect(f.DeletePods(ctx, waitNamespace, gpuPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, waitNamespace, gpuPods)
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			By("the reboot of the node, and the wait for the resolve of the impact")

			rebootRequestName := framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), f1Reboot)
			rebootRequest := f.WaitForRemediationRequest(ctx, rebootRequestName)
			Expect(rebootRequest.Spec.RecoveryAction).To(Equal(f1Reboot))
			Expect(rebootRequest.Spec.ImpactSelector).To(Equal(framework.NodeSelector(nodeName)))
			Expect(rebootRequest.Spec.IncidentRef).To(Equal(f.IncidentRef(nodeName)))

			incident, err = f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(metav1.IsControlledBy(rebootRequest, incident)).To(BeTrue())

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)
			f1WaitForState(ctx, nodeName, incidentv1alpha1.NodeStateRemediating)

			Expect(f.SetRemediationRequestConditions(ctx, rebootRequestName, metav1.Condition{
				Type:    incidentv1alpha1.ConditionAccepted,
				Status:  metav1.ConditionTrue,
				Reason:  "Accepted",
				Message: "Rebooting the node",
			})).To(Succeed())
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			Expect(f.CompleteRemediationRequest(ctx, rebootRequestName, true, "The node rebooted")).To(Succeed())
			Consistently(ctx, func() *metav1.Condition {
				return f.Condition(ctx, nodeName, incidentv1alpha1.ConditionRemediated)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(HaveField("Reason", incidentv1alpha1.ReasonInProgress), "the remediation waits for the impacts to resolve")

			incident, err = f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Status.Remediation).To(HaveField("Plan", Not(BeNil())))

			By("kubectl get incidents prints the reason of each stage")
			f1ExpectIncidentRow(ctx, nodeName, incidentv1alpha1.ReasonInProgress)

			By("the health check client of the node reports the resolve of the impact in the annotation of the node")
			f1Annotate(ctx, nodeName, f1FailureEnd)

			Eventually(ctx, func(g Gomega) {
				last := states.Last()
				f1ExpectResolved(g, last)
				g.Expect(last.Spec.Incidents).To(
					ContainElement(HaveField("Impact", ContainElement(f1NodeImpact(f1HealthCheckAgent, f1Reason, true)))),
					"the end in the annotation resolves the impact of the client",
				)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the revalidation runs the test of the reboot")

			var validationRequest incidentv1alpha1.ValidationRequest

			Eventually(ctx, func(g Gomega) {
				validationRequests, err := f.ValidationRequestsOfNode(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(validationRequests).To(HaveLen(1))

				validationRequest = validationRequests[0]
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed(), "no ValidationRequest of the node %s", nodeName)

			Expect(validationRequest.Name).To(Equal(rebootRequestName), "the revalidation keeps the name of the reboot")
			Expect(validationRequest.Spec.Tests).To(Equal([]string{f1Test}))
			Expect(validationRequest.Spec.Trigger).To(Equal(incidentv1alpha1.ValidationTriggerRevalidation))
			Expect(validationRequest.Spec.IncidentRef).To(HaveValue(Equal(f.IncidentRef(nodeName))))
			Expect(metav1.IsControlledBy(&validationRequest, states.Last())).To(BeTrue())

			Eventually(ctx, func() *incidentv1alpha1.RemediationStatus {
				return states.Last().Status.Remediation
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(And(Not(BeNil()), HaveField("Plan.Tests", Equal([]string{f1Test}))))

			By("the test passes, and the release")

			released := waitForUnquarantine(ctx, nodeName, states)

			remediated := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
			Expect(remediated).To(And(
				Not(BeNil()),
				HaveField("Status", metav1.ConditionTrue),
				HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
			))

			unquarantined := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
			Expect(unquarantined).NotTo(BeNil(), "the Incident %s has no condition Quarantined", nodeName)
			Expect(unquarantined.Status).To(Equal(metav1.ConditionFalse))
			Expect(unquarantined.Message).To(Equal("Unquarantined"))
			Expect(unquarantined.LastTransitionTime.IsZero()).To(BeFalse())
			Expect(released.Status.Quarantine).NotTo(BeNil())
			Expect(released.Status.Quarantine.Plan).To(
				HaveField("Operation", incidentv1alpha1.QuarantineOperationUnquarantine),
			)

			By("the states of the pipeline in order, and no state after the release")

			Eventually(ctx, func(g Gomega) {
				seen := states.States()
				g.Expect(seen).NotTo(BeEmpty())
				g.Expect(seen[len(seen)-1]).To(BeEmpty(), "the release ends the states: %v", seen)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			seen := states.States()
			f1ExpectPipelineOrder(seen[:len(seen)-1])

			By("the garbage collector deletes the requests of the released Incident")

			rebootRequestGone := &incidentv1alpha1.RemediationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: rebootRequestName},
			}
			Expect(f.WaitForGone(ctx, rebootRequestGone)).To(Succeed())

			validationRequestGone := &incidentv1alpha1.ValidationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: validationRequest.Name},
			}
			Expect(f.WaitForGone(ctx, validationRequestGone)).To(Succeed())

			By("a second failure that only the support can repair quarantines the node with a new Incident")

			evictNamespace := createFlowNamespace(ctx, "f1", f1EvictNamespace)
			laterPods := f.CreatePods(ctx, evictNamespace, nodeName, 1, framework.PodOptions{})
			f.WaitForPodsRunning(ctx, evictNamespace, laterPods)

			f.Report(ctx, f1UnsupportedFailure(nodeName))
			waitForQuarantine(ctx, nodeName)
			f1ExpectQuarantinePlan(ctx, nodeName)

			incident, err = f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.UID).NotTo(Equal(released.UID))

			By("the drain evicts the pod that started after the release")
			f.WaitForPodsDeleted(ctx, evictNamespace, laterPods)

			By("the remediation fails when the plugin refuses CONTACT_SUPPORT")

			supportRequestName := framework.RemediationRequestName(
				nodeName,
				framework.NodeSelector(nodeName),
				f1ContactSupport,
			)
			supportRequest := f.WaitForRemediationRequest(ctx, supportRequestName)
			Expect(supportRequest.Spec.RecoveryAction).To(Equal(f1ContactSupport))
			Expect(supportRequest.Spec.IncidentRef).To(Equal(f.IncidentRef(nodeName)))
			Expect(metav1.IsControlledBy(supportRequest, incident)).To(BeTrue())

			Expect(f.SetRemediationRequestConditions(ctx, supportRequestName, metav1.Condition{
				Type:    incidentv1alpha1.ConditionAccepted,
				Status:  metav1.ConditionFalse,
				Reason:  "Unsupported",
				Message: "No remediation plugin performs " + f1ContactSupport,
			})).To(Succeed())

			failed := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
			)
			Expect(failed.Message).To(Equal("The RemediationRequest " + supportRequestName +
				" was refused: No remediation plugin performs " + f1ContactSupport))
			f1WaitForState(ctx, nodeName, incidentv1alpha1.NodeStateRemediationFailed)

			By("the quarantine holds the node with no test after the resolve of the impact")
			f.Report(ctx, f1UnsupportedFailure(nodeName).Resolved())

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
			)
			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, nodeName, incidentv1alpha1.ConditionQuarantined)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(And(
					Not(BeNil()),
					HaveField("Status", metav1.ConditionTrue),
					HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
					HaveField("Message", "Holding the node: the remediation failed"),
				))

			Expect(f.ValidationRequestsOfNode(ctx, nodeName)).To(BeEmpty())

			heldNode, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(heldNode.Spec.Unschedulable).To(BeTrue(), "the hold keeps the cordon of the node %s", nodeName)
			f1WaitForState(ctx, nodeName, incidentv1alpha1.NodeStateRemediationFailed)

			By("kubectl get incidents prints the failed remediation")
			f1ExpectIncidentRow(ctx, nodeName, incidentv1alpha1.ReasonFailed)

			By("the operator deletes the Incident: its request goes, and the node stays cordoned")

			held, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(held.Status.Quarantine).NotTo(BeNil())

			plan := held.Status.Quarantine.Plan.DeepCopy()
			Expect(plan).NotTo(BeNil())

			Expect(f.DeleteAndWait(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})).
				To(Succeed())

			deleted := states.WaitForDeletion(ctx)
			f1ExpectResolved(Default, deleted)

			remediatedReason := incidentv1alpha1.ConditionReason(
				deleted.Status.Conditions,
				incidentv1alpha1.ConditionRemediated,
			)
			Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonFailed))

			supportRequestGone := &incidentv1alpha1.RemediationRequest{
				ObjectMeta: metav1.ObjectMeta{Name: supportRequestName},
			}
			Expect(f.WaitForGone(ctx, supportRequestGone)).To(Succeed())

			heldNode, err = f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(heldNode.Spec.Unschedulable).To(BeTrue(), "a deleted Incident leaves its Node as it is")

			By("the operator removes the marks of the plan, and nothing applies them again")

			Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
				for _, taint := range plan.Taints {
					node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(onNode corev1.Taint) bool {
						return onNode.Key == taint.Key && onNode.Effect == taint.Effect
					})
				}

				for _, label := range plan.Labels {
					delete(node.Labels, label.Key)
				}

				if plan.Cordon != nil {
					node.Spec.Unschedulable = false
				}
			})).To(Succeed())

			Consistently(ctx, func(g Gomega) {
				node, err := f.GetNode(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeFalse(), "the hold applies nothing again")
				g.Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", quarantineTaint.Key)))
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())
		})
})

// f1UnsupportedFailure returns the second failure: a GPU of the node whose recovery ladder needs the support.
func f1UnsupportedFailure(nodeName string) *framework.IncidentBuilder {
	return framework.NewIncident(nodeName).
		WithDevice(framework.GPU, "gpu-1").
		WithReason(f1UnsupportedReason).
		WithLadder(framework.Step(incidentv1.ScopeType_NODE, f1ContactSupport))
}

// f1RunningHealthCheckPod waits for a running pod of the health check client of the field selector, and returns it.
func f1RunningHealthCheckPod(ctx context.Context, fieldSelector string) *corev1.Pod {
	GinkgoHelper()

	listOptions := metav1.ListOptions{
		LabelSelector: f1HealthCheckSelector,
		FieldSelector: fieldSelector + ",status.phase=" + string(corev1.PodRunning),
	}

	var running *corev1.Pod

	Eventually(ctx, func(g Gomega) {
		pods, err := f.Clientset.CoreV1().
			Pods(sharedtypes.ReleaseNamespace).
			List(ctx, listOptions)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pods.Items).NotTo(BeEmpty(), "no running pod of the health check client with %s", fieldSelector)

		running = &pods.Items[0]
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	return running
}

// f1Annotate sets the annotation of the health check client on the node, or removes it for an empty value.
func f1Annotate(ctx context.Context, nodeName, value string) {
	GinkgoHelper()

	err := f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
		if value == "" {
			delete(node.Annotations, f1HealthCheckAnnotation)

			return
		}

		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}

		node.Annotations[f1HealthCheckAnnotation] = value
	})
	Expect(err).NotTo(HaveOccurred())
}

// f1ExpectQuarantinePlan checks that the quarantine plan of the Incident of the node has the cordon and the taint.
func f1ExpectQuarantinePlan(ctx context.Context, nodeName string) {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Quarantine).NotTo(BeNil(), "the Incident %s has no quarantine status", nodeName)
	Expect(incident.Status.Quarantine.Plan).To(And(
		HaveField("Operation", incidentv1alpha1.QuarantineOperationQuarantine),
		HaveField("Cordon", Not(BeNil())),
		HaveField("Taints", ConsistOf(And(
			HaveField("Key", quarantineTaint.Key),
			HaveField("Effect", quarantineTaint.Effect),
		))),
	))
}

// f1NodeImpact matches an impact of a node entry with the agent and the reason: it names no GPU.
func f1NodeImpact(agent, reason string, resolved bool) OmegaMatcher {
	return And(
		HaveField("Entity", BeEmpty()),
		HaveField("Reason", reason),
		HaveField("Agent", agent),
		HaveField("Resolved", resolved),
	)
}

// f1ExpectResolved checks that the Incident has an impact, and that the incident service recorded the end of each.
func f1ExpectResolved(g Gomega, incident *incidentv1alpha1.Incident) {
	g.Expect(incident).NotTo(BeNil(), "no Incident")
	g.Expect(incident.Spec.Incidents).To(ContainElement(HaveField("Impact", Not(BeEmpty()))), "no impact")

	resolved := incidentv1alpha1.IncidentResolved(&incident.Spec)
	g.Expect(resolved).To(BeTrue(), "the impacts of the node %s are unresolved", incident.Name)
}

// f1WaitForState waits until the conditions of the Incident of the node give the state of the pipeline.
func f1WaitForState(ctx context.Context, nodeName string, state incidentv1alpha1.NodeState) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		incident, err := f.GetIncident(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(incidentv1alpha1.NodeStateOf(incident)).To(Equal(state))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "the state of the node %s", nodeName)
}

// f1ExpectPipelineOrder checks that each state in seen comes later in the pipeline: a short state can go unseen.
func f1ExpectPipelineOrder(seen []string) {
	GinkgoHelper()

	order := []incidentv1alpha1.NodeState{
		incidentv1alpha1.NodeStateQuarantined,
		incidentv1alpha1.NodeStateDraining,
		incidentv1alpha1.NodeStateDrainSucceeded,
		incidentv1alpha1.NodeStateLogCollecting,
		incidentv1alpha1.NodeStateLogCollectionSucceeded,
		incidentv1alpha1.NodeStateRemediating,
		incidentv1alpha1.NodeStateRemediationSucceeded,
	}

	last := -1

	for _, value := range seen {
		position := slices.Index(order, incidentv1alpha1.NodeState(value))
		Expect(position).To(BeNumerically(">", last), "the state %q comes after the state before it in %v", value, seen)
		last = position
	}
}

// f1ExpectIncidentRow waits until kubectl get incidents prints the Incident of the node with the reason of Remediated.
func f1ExpectIncidentRow(ctx context.Context, nodeName, remediated string) {
	GinkgoHelper()

	groupVersion := incidentv1alpha1.GroupVersion
	if f.IncidentsFromAPIServer {
		groupVersion = incidentv1alpha1.APIGroupVersion
	}

	path := "/apis/" + groupVersion.String() + "/incidents/" + nodeName
	columns := []string{"Name", "Paused", "Quarantined", "Drained", "LogCollected", "Remediated", "Age"}

	Eventually(ctx, func(g Gomega) {
		table, err := getTable(ctx, path)
		g.Expect(err).NotTo(HaveOccurred())

		var printed []string
		for _, column := range table.ColumnDefinitions {
			printed = append(printed, column.Name)
		}

		g.Expect(printed).To(Equal(columns))
		g.Expect(table.Rows).To(HaveLen(1))
		g.Expect(table.Rows[0].Cells).To(HaveExactElements(
			nodeName,
			Or(BeNil(), BeFalse()),
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.ReasonSucceeded,
			remediated,
			Not(BeEmpty()),
		))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed(), "kubectl get incidents %s", nodeName)
}
