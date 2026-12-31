//go:build e2e

package flows

import (
	"context"
	"maps"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	logcollectorpod "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/pod"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The reports of the flow F4 on a KWOK node.
const (
	// f4Reason is the reason of the failure of the node, whose validation test ends it.
	f4Reason = "F4NodeFailure"
	// f4UnmatchedReason is the reason of a failure of a GPU that no rule of a flow selects.
	f4UnmatchedReason = "F4UnknownCheck"
	// f4UnmatchedGPU is the ID of the GPU of the failure that no rule selects.
	f4UnmatchedGPU = "gpu-0"
	// f4UUIDv7Name matches the name that the apiserver gives to a report: a UUIDv7 in lowercase, which sorts by time.
	f4UUIDv7Name = `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`
)

// The test of the flow F4.
const (
	// f4Test is the Job test of the revalidation after the reboot, and the validation test of the failure.
	f4Test = "e2e-f4-revalidation"
	// f4TestJob is the template of f4Test: a Job that passes with `/pause -v` of the pause image, and at once on KWOK.
	f4TestJob = `{"apiVersion": "batch/v1", "kind": "Job", "spec": {"template": {"spec": {"containers": [` +
		`{"name": "test", "image": "` + framework.PauseImage + `", "command": ["/pause", "-v"]}]}}}}`
)

// The drain of the flow F4.
const (
	// f4DeleteTimeout is the timeout of the mode DeleteAfterTimeout: the CRD refuses a timeout under one minute.
	f4DeleteTimeout = time.Minute
	// f4Finalizer keeps a deleted pod of the flow in termination.
	f4Finalizer = framework.TestLabelPrefix + "block-deletion"
)

// f4OtherTaint is the taint that someone else puts on the node before the quarantine.
var f4OtherTaint = corev1.Taint{
	Key:    "manual-taint",
	Value:  "true",
	Effect: corev1.TaintEffectNoSchedule,
}

// f4Policies returns the Job test and the policy of the flow: one rule with each stage, and a pod policy for each mode.
func f4Policies() []client.Object {
	prefix := flowNamespacePrefix("f4")
	labelled := []string{prefix + "labelled-*"}

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f4"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       "f4-node",
				Match:      flowMatch("f4", f4Reason),
				Quarantine: cordonAndTaint(),
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{
						{
							Namespaces: []string{prefix + "system-*"},
							Mode:       incidentv1alpha1.DrainModeSkip,
						},
						{
							Namespaces:  labelled,
							PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"protected": "yes"}},
							Mode:        incidentv1alpha1.DrainModeWaitForCompletion,
						},
						{
							Namespaces: labelled,
							PodSelector: &metav1.LabelSelector{
								MatchExpressions: []metav1.LabelSelectorRequirement{{
									Key:      "role",
									Operator: metav1.LabelSelectorOpIn,
									Values:   []string{"worker", "overlap"},
								}},
							},
							Mode: incidentv1alpha1.DrainModeEvict,
						},
						{
							Namespaces:  labelled,
							PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"role": "bounded"}},
							Mode:        incidentv1alpha1.DrainModeDeleteAfterTimeout,
							Timeout:     &metav1.Duration{Duration: f4DeleteTimeout},
						},
						{
							Namespaces: []string{prefix + "evict-*"},
							Mode:       incidentv1alpha1.DrainModeEvict,
						},
						{
							Namespaces: []string{prefix + "timeout-*"},
							Mode:       incidentv1alpha1.DrainModeDeleteAfterTimeout,
							Timeout:    &metav1.Duration{Duration: f4DeleteTimeout},
						},
						{
							Namespaces: []string{prefix + "wait-*"},
							Mode:       incidentv1alpha1.DrainModeWaitForCompletion,
						},
						{
							Namespaces: []string{prefix + "external-*"},
							Mode:       incidentv1alpha1.DrainModeExternal,
						},
					},
				},
				LogCollection: &incidentv1alpha1.LogCollectionPolicy{Enabled: true},
				Remediation:   &incidentv1alpha1.RemediationPolicy{Enabled: true},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: f4Test}},
				},
			}},
		},
	}

	test := &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: f4Test},
		Spec: incidentv1alpha1.ValidationTestSpec{
			Template: &runtime.RawExtension{Raw: []byte(f4TestJob)},
			SuccessCondition: &incidentv1alpha1.ConditionMatch{
				Type:   "Complete",
				Status: metav1.ConditionTrue,
			},
			FailureCondition: &incidentv1alpha1.ConditionMatch{
				Type:   "Failed",
				Status: metav1.ConditionTrue,
			},
			Timeout: &metav1.Duration{Duration: 5 * time.Minute},
		},
	}

	return []client.Object{policy, test}
}

// f4ExpectPodsRunning checks that each pod is Running, with no deletion.
func f4ExpectPodsRunning(ctx context.Context, namespace string, names ...string) {
	GinkgoHelper()

	for _, name := range names {
		pod, err := f.GetPod(ctx, namespace, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.DeletionTimestamp).To(BeNil(), "the pod %s/%s has a deletion timestamp", namespace, name)
		Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), "the phase of the pod %s/%s", namespace, name)
	}
}

// f4ConsistentlyPodsStay checks for the duration that each pod of each namespace exists with no deletion.
func f4ConsistentlyPodsStay(ctx context.Context, duration time.Duration, pods map[string][]string) {
	GinkgoHelper()

	Consistently(ctx, func(g Gomega) {
		for namespace, names := range pods {
			for _, name := range names {
				pod, err := f.GetPod(ctx, namespace, name)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).To(BeNil(), "the pod %s/%s has a deletion timestamp", namespace, name)
			}
		}
	}).
		WithTimeout(duration).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// f4CompletePod sets the phase of the pod to Succeeded. KWOK does not run the container, so the flow ends the workload.
func f4CompletePod(ctx context.Context, namespace, name string) {
	GinkgoHelper()

	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		pod, err := f.GetPod(ctx, namespace, name)
		if err != nil {
			return err
		}

		pod.Status.Phase = corev1.PodSucceeded

		return f.Client.
			Status().
			Update(ctx, pod)
	})
	Expect(err).NotTo(HaveOccurred())
}

// f4NodeEntry matches the entries of an Incident with one impact in the NodeFailed entry of the node: the failure.
func f4NodeEntry(nodeName string, resolved bool) OmegaMatcher {
	return And(
		ContainElement(And(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Selector", HaveValue(Equal(framework.NodeSelector(nodeName)))),
			HaveField("Impact", ConsistOf(And(
				HaveField("Entity", BeEmpty()),
				HaveField("Reason", f4Reason),
				HaveField("Agent", framework.Agent),
				HaveField("Resolved", resolved),
				HaveField("ValidationTests", Equal([]string{f4Test})),
			))),
		)),
		HaveEach(Or(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Impact", BeEmpty()),
		)),
	)
}

// Flow F4 drains a busy node that someone else cordoned and tainted, collects its logs, reboots it and validates it.
var _ = Describe("Flow F4: a busy node", func() {
	// NVSentinel: tests/fault_quarantine_test.go: TestDontCordonIfEventDoesntMatchCELExpression
	// NVSentinel: tests/fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ adds its taints to pre-cordoned node
	// NVSentinel: tests/fault_quarantine_test.go: TestPreCordonedNodeHandling: FQ clears its taints on healthy event
	// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain
	// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain: custom drain completes when the DrainRequest is marked done
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: all eviction modes in single drain cycle
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerEvictionModes: drainer resumes work after restart
	// NVSentinel: tests/node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies
	// NVSentinel: tests/node_drainer_pod_policies_test.go: TestNodeDrainerPodPolicies: policies isolate workloads and survive a drainer restart
	It("keeps an INFO, a dry run and an unmatched failure out of the pipeline, then drains a busy node in each mode, "+
		"collects its logs, reboots and validates the node, and releases it",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f4", framework.KWOK, 1)[0]
			incidentRef := f.IncidentRef(nodeName)
			run := string(uuid.NewUUID())

			systemNamespace := createFlowNamespace(ctx, "f4", "system")
			evictNamespace := createFlowNamespace(ctx, "f4", "evict")
			waitNamespace := createFlowNamespace(ctx, "f4", "wait")
			timeoutNamespace := createFlowNamespace(ctx, "f4", "timeout")
			labelledNamespace := createFlowNamespace(ctx, "f4", "labelled")
			externalNamespace := createFlowNamespace(ctx, "f4", "external")

			systemPods := f.CreatePods(ctx, systemNamespace, nodeName, 1, framework.PodOptions{})
			evictPods := f.CreatePods(ctx, evictNamespace, nodeName, 1, framework.PodOptions{})
			waitPods := f.CreatePods(ctx, waitNamespace, nodeName, 1, framework.PodOptions{})
			timeoutPods := f.CreatePods(ctx, timeoutNamespace, nodeName, 1, framework.PodOptions{})
			externalPods := f.CreatePods(ctx, externalNamespace, nodeName, 2, framework.PodOptions{})
			finalizerPod := f.CreatePods(ctx, evictNamespace, nodeName, 1, framework.PodOptions{
				Finalizers: []string{f4Finalizer},
			})[0]

			DeferCleanup(func(ctx context.Context) {
				Expect(f.RemovePodFinalizers(ctx, evictNamespace, finalizerPod)).To(Succeed())
			})

			workloadLabels := map[string]map[string]string{
				"worker":    {"role": "worker"},
				"protected": {"role": "overlap", "protected": "yes"},
				"bounded":   {"role": "bounded"},
				"unmatched": nil,
			}
			labelledPods := map[string]string{}

			for workload, labels := range workloadLabels {
				labelledPods[workload] = f.CreatePods(ctx, labelledNamespace, nodeName, 1, framework.PodOptions{
					Labels: labels,
				})[0]
			}

			f.WaitForPodsRunning(ctx, systemNamespace, systemPods)
			f.WaitForPodsRunning(ctx, evictNamespace, append([]string{finalizerPod}, evictPods...))
			f.WaitForPodsRunning(ctx, waitNamespace, waitPods)
			f.WaitForPodsRunning(ctx, timeoutNamespace, timeoutPods)
			f.WaitForPodsRunning(ctx, labelledNamespace, slices.Collect(maps.Values(labelledPods)))
			f.WaitForPodsRunning(ctx, externalNamespace, externalPods)

			states := f.RecordStates(ctx, nodeName)

			By("an INFO incident and a dry run, also of an end, give a report each and no Incident")

			info := framework.NewIncident(nodeName).
				WithReason(f4Reason).
				WithMeasurement("run", wrapperspb.String(run)).
				Info()
			dryRun := framework.NewIncident(nodeName).
				WithReason(f4Reason).
				WithMeasurement("run", wrapperspb.String(run)).
				DryRun()
			dryRunEnd := framework.NewIncident(nodeName).
				WithReason(f4Reason).
				WithMeasurement("run", wrapperspb.String(run)).
				Resolved().
				DryRun()

			onlyReports := map[*framework.IncidentBuilder]*incidentv1alpha1.IncidentReport{}

			for _, reported := range []*framework.IncidentBuilder{info, dryRun, dryRunEnd} {
				f.Report(ctx, reported)

				created, err := f.Reports(ctx, reported)
				Expect(err).NotTo(HaveOccurred())
				Expect(created).To(HaveLen(1))
				Expect(created[0].Name).To(MatchRegexp(f4UUIDv7Name))

				onlyReports[reported] = &created[0]
			}

			Expect(onlyReports[info].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusInfo), HaveField("DryRun", false)))
			Expect(onlyReports[dryRun].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusCritical), HaveField("DryRun", true)))
			Expect(onlyReports[dryRunEnd].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusResolved), HaveField("DryRun", true)))

			_, err := f.GetIncident(ctx, nodeName)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", nodeName, err)

			By("a failure that no rule matches gives a report, and no Incident and no quarantine")

			unmatched := framework.NewGPUIncident(nodeName, f4UnmatchedGPU).
				WithReason(f4UnmatchedReason).
				WithMeasurement("run", wrapperspb.String(run))
			f.Report(ctx, unmatched)

			unmatchedReports, err := f.Reports(ctx, unmatched)
			Expect(err).NotTo(HaveOccurred())
			Expect(unmatchedReports).To(HaveLen(1))

			Consistently(ctx, func(g Gomega) {
				_, err := f.GetIncident(ctx, nodeName)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", nodeName, err)

				node, err := f.GetNode(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
				g.Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", quarantineTaint.Key)))
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("someone else cordons the node, and adds a taint")
			Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
				node.Spec.Unschedulable = true
				node.Spec.Taints = append(node.Spec.Taints, f4OtherTaint)
			})).To(Succeed())

			By("a failure with a validation test quarantines the node, and keeps the cordon and the taint of someone else")

			failure := framework.NewIncident(nodeName).
				WithReason(f4Reason).
				WithTests(f4Test)
			f.Report(ctx, failure)
			waitForQuarantine(ctx, nodeName)

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Taints).To(ContainElement(HaveField("Key", f4OtherTaint.Key)))

			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Spec.Incidents).To(f4NodeEntry(nodeName, false))

			By("the drain starts, and gives the External pods to a drain plugin in a DrainRequest of the Incident")
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			start := drainStart(ctx, nodeName)

			drainRequest := f.WaitForDrainRequest(ctx, nodeName)
			Expect(drainRequest.Namespace).To(Equal(sharedtypes.ReleaseNamespace))
			Expect(drainRequest.Spec.IncidentRef).To(Equal(incidentRef))
			Expect(drainRequest.Spec.NodeName).To(Equal(nodeName))
			Expect(drainRequest.Spec.Pods).To(HaveLen(1))
			Expect(drainRequest.Spec.Pods).To(HaveKeyWithValue(externalNamespace, ConsistOf(externalPods)))
			Expect(metav1.IsControlledBy(drainRequest, incident)).To(BeTrue())

			By("a plugin reads the Incident through the reference, in the API group that serves the Incidents")

			mapping, err := f.Client.
				RESTMapper().
				RESTMapping(schema.GroupKind{
					Group: *drainRequest.Spec.IncidentRef.APIGroup,
					Kind:  drainRequest.Spec.IncidentRef.Kind,
				})
			Expect(err).NotTo(HaveOccurred())

			referenced := &unstructured.Unstructured{}
			referenced.SetGroupVersionKind(mapping.GroupVersionKind)
			Expect(f.Client.Get(ctx, client.ObjectKey{Name: drainRequest.Spec.IncidentRef.Name}, referenced)).To(Succeed())
			Expect(referenced.GetUID()).To(Equal(incident.UID))

			By("Evict: the drain evicts the pods at once, also a pod that its labels select")
			f.WaitForPodsDeleted(ctx, evictNamespace, evictPods)
			f.WaitForPodsDeleted(ctx, labelledNamespace, []string{labelledPods["worker"]})

			By("Evict: a pod with a finalizer stays in termination")
			Expect(f.DeletePods(ctx, evictNamespace, []string{finalizerPod})).To(Succeed())

			Eventually(ctx, func(g Gomega) {
				pod, err := f.GetPod(ctx, evictNamespace, finalizerPod)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).NotTo(BeNil())
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())
			Consistently(ctx, func() error {
				_, err := f.GetPod(ctx, evictNamespace, finalizerPod)
				return err
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("Skip, WaitForCompletion and External: the pods stay, also a pod whose first pod policy waits")
			f4ConsistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{
				systemNamespace:   systemPods,
				waitNamespace:     waitPods,
				labelledNamespace: {labelledPods["protected"], labelledPods["unmatched"]},
				externalNamespace: externalPods,
			})

			By("DeleteAfterTimeout: the pods stay until the timeout from the start of the drain")

			if remaining := time.Until(start.Add(f4DeleteTimeout - 5*time.Second)); remaining > 0 {
				f4ConsistentlyPodsStay(ctx, remaining, map[string][]string{
					waitNamespace:     waitPods,
					timeoutNamespace:  timeoutPods,
					labelledNamespace: {labelledPods["bounded"]},
				})
			}

			By("DeleteAfterTimeout: the drain deletes the pods after the timeout, and does not wait for WaitForCompletion")
			f.WaitForPodsDeleted(ctx, timeoutNamespace, timeoutPods)
			f.WaitForPodsDeleted(ctx, labelledNamespace, []string{labelledPods["bounded"]})

			By("the drain goes on after a restart of the drainer")
			Expect(f.RestartControllers(ctx, framework.ControllerManager)).To(Succeed())

			By("WaitForCompletion: the pods still stay, and the drain waits for them")
			f4ExpectPodsRunning(ctx, waitNamespace, waitPods...)
			f4ExpectPodsRunning(ctx, labelledNamespace, labelledPods["protected"])

			drained := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
			Expect(drained).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))

			By("WaitForCompletion: after the end of its pods, the drain waits for the plugin with its pods on the node")
			Expect(f.DeletePods(ctx, waitNamespace, waitPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, waitNamespace, waitPods)
			f4CompletePod(ctx, labelledNamespace, labelledPods["protected"])

			waitMessage := "Waiting for the DrainRequest " + sharedtypes.ReleaseNamespace + "/" + drainRequest.Name

			Eventually(ctx, func(g Gomega) {
				waiting := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
				g.Expect(waiting).To(And(
					HaveField("Reason", incidentv1alpha1.ReasonInProgress),
					HaveField("Message", waitMessage),
				))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())
			f4ConsistentlyPodsStay(ctx, framework.NeverTimeout, map[string][]string{externalNamespace: externalPods})

			By("the plugin moves its pods and completes the DrainRequest, and Drained is Succeeded with its first start")
			Expect(f.DeletePods(ctx, externalNamespace, externalPods)).To(Succeed())
			f.WaitForPodsDeleted(ctx, externalNamespace, externalPods)
			Expect(f.CompleteDrainRequest(ctx, drainRequest)).To(Succeed())

			drainedCondition := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(drainedCondition.Message).To(Equal("Drained the node"))
			Expect(drainStatus(ctx, nodeName)).To(HaveField("Plan.Devices", BeEmpty()))
			Expect(drainStart(ctx, nodeName)).To(BeTemporally("==", start), "the restart kept the start of the drain")

			drainRequests, err := f.DrainRequestsOfIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(drainRequests).To(HaveLen(1), "the DrainRequest stays with its Incident")
			waitForEvent(ctx, incidentv1alpha1.IncidentKind, incident.UID, corev1.EventTypeNormal, "Drained")

			By("the drain keeps the pod that no pod policy selects, the completed pod and the system pods")
			f4ExpectPodsRunning(ctx, labelledNamespace, labelledPods["unmatched"])

			protected, err := f.GetPod(ctx, labelledNamespace, labelledPods["protected"])
			Expect(err).NotTo(HaveOccurred())
			Expect(protected.DeletionTimestamp).To(BeNil())
			Expect(protected.Status.Phase).To(Equal(corev1.PodSucceeded))
			f.ConsistentlyPodsExist(ctx, systemNamespace, systemPods)

			By("the log collection runs after the drain, in a pod on the node that the Incident owns")

			collectorName := logcollectorpod.Name(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)

			var collector *corev1.Pod

			Eventually(ctx, func(g Gomega) {
				var err error

				collector, err = f.GetPod(ctx, sharedtypes.ReleaseNamespace, collectorName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(collector.Status.Phase).To(Equal(corev1.PodSucceeded))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Expect(collector.Spec.NodeName).To(Equal(nodeName))
			Expect(collector.Labels).To(HaveKeyWithValue(incidentv1alpha1.LogCollectorLabel, "true"))
			Expect(collector.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
			Expect(metav1.IsControlledBy(collector, incident)).To(BeTrue())
			Expect(collector.CreationTimestamp.Time).NotTo(BeTemporally("<", drainedCondition.LastTransitionTime.Time))

			collected := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionLogCollected,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(collected.Message).To(Equal("The pod " + collectorName + " of the log collection ended with the " +
				"phase Succeeded"))
			waitForEvent(ctx, incidentv1alpha1.IncidentKind, incident.UID, corev1.EventTypeNormal, "LogCollected")

			By("the remediation asks for the reboot of the node only after the log collection")

			rebootName := framework.RemediationRequestName(
				nodeName,
				framework.NodeSelector(nodeName),
				framework.DefaultAction,
			)
			rebootRequest := f.WaitForRemediationRequest(ctx, rebootName)
			Expect(rebootRequest.CreationTimestamp.Time).NotTo(BeTemporally("<", collected.LastTransitionTime.Time))
			Expect(rebootRequest.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
			Expect(rebootRequest.Spec.ImpactSelector).To(Equal(framework.NodeSelector(nodeName)))
			Expect(rebootRequest.Spec.IncidentRef).To(Equal(incidentRef))
			Expect(metav1.IsControlledBy(rebootRequest, incident)).To(BeTrue())
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			By("the reboot ends, and the revalidation creates the ValidationRequest of the Job test of the node")
			Expect(f.CompleteRemediationRequest(ctx, rebootName, true, "The node rebooted")).To(Succeed())

			var validationRequests []incidentv1alpha1.ValidationRequest

			Eventually(ctx, func() ([]incidentv1alpha1.ValidationRequest, error) {
				var err error

				validationRequests, err = f.ValidationRequestsOfNode(ctx, nodeName)

				return validationRequests, err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(HaveLen(1))

			validationRequest := validationRequests[0]
			Expect(validationRequest.Spec.Tests).To(Equal([]string{f4Test}))
			Expect(validationRequest.Spec.Trigger).To(Equal(incidentv1alpha1.ValidationTriggerRevalidation))
			Expect(validationRequest.Spec.IncidentRef).To(HaveValue(Equal(incidentRef)))
			Expect(metav1.IsControlledBy(&validationRequest, incident)).To(BeTrue())

			By("the passed test resolves the impact, and the release keeps the taint of someone else")

			released := waitForUnquarantine(ctx, nodeName, states)

			remediated := meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
			Expect(remediated).To(And(
				Not(BeNil()),
				HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
				HaveField("Message", "Remediated and validated: Node "+nodeName),
			))
			Expect(released.Status.Remediation).To(And(
				HaveField("Plan.Tests", Equal([]string{f4Test})),
				HaveField("Plan.Targets", ConsistOf(HaveField("Tests", Equal([]string{f4Test})))),
			))
			Expect(released.Spec.Incidents).To(f4NodeEntry(nodeName, true))
			Expect(released.Status.Quarantine).
				To(HaveField("Plan.Operation", incidentv1alpha1.QuarantineOperationUnquarantine))

			node, err = f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Taints).To(ContainElement(HaveField("Key", f4OtherTaint.Key)))
			waitForEvent(ctx, incidentv1alpha1.IncidentKind, incident.UID, corev1.EventTypeNormal, "Remediated")

			By("the pod of the log collection goes with the Incident")

			collector = &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: sharedtypes.ReleaseNamespace,
					Name:      collectorName,
				},
			}
			Expect(f.WaitForGone(ctx, collector)).To(Succeed())
		})
})
