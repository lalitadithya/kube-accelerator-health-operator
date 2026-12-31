//go:build e2e

package flows

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The LifecyclePolicy and the ValidationTests of F8.
const (
	// f8Policy is the LifecyclePolicy of F8.
	f8Policy = "e2e-f8"
	// f8Rule is the NewNode rule of F8, which runs both tests on each rack of new nodes.
	f8Rule = "f8-racks"
	// f8JobTestName is a Job test, which passes at once on a KWOK node.
	f8JobTestName = "e2e-f8-job"
	// f8RunnerTestName is a test of the stand-in test runner, which the flow passes or fails.
	f8RunnerTestName = "e2e-f8-runner"
)

// f8RunnerGVK is the kind of the stand-in test runner.
var f8RunnerGVK = schema.GroupVersionKind{
	Group:   "e2e.accelerator-health.node.x-k8s.io",
	Version: "v1alpha1",
	Kind:    "Certification",
}

// The conditions of the stand-in test runner.
const (
	// f8RunnerInProgress is the condition of a run that has not ended.
	f8RunnerInProgress = "InProgress"
	// f8RunnerSucceeded is the condition of a run that passed.
	f8RunnerSucceeded = "Succeeded"
	// f8RunnerFailed is the condition of a run that failed.
	f8RunnerFailed = "Failed"
)

// The labels of the new nodes of F8, and the flags of the controller-manager for the new nodes.
const (
	// f8RackLabel groups the new nodes of F8 into the batches of their racks.
	f8RackLabel = framework.TestLabelPrefix + "rack"
	// f8ReadyLabel is the label that the readiness criterion of the Tiltfile reads.
	f8ReadyLabel = framework.TestLabelPrefix + "ready"
	// f8GateTaintFlag is the flag of the gate taint of the new nodes.
	f8GateTaintFlag = "--new-node-gate-taint"
	// f8BatchPeriodFlag is the flag of the batch period of the new nodes.
	f8BatchPeriodFlag = "--new-node-batch-period"
	// f8ReadinessConfigFlag is the flag of the file of the readiness criteria.
	f8ReadinessConfigFlag = "--readiness-config"
)

// The racks of the new nodes of F8.
const (
	// f8PassRack is the rack of two new nodes that pass the tests: one of them is not ready at first.
	f8PassRack = "rack-pass"
	// f8FailRack is the rack of one new node that fails the runner test.
	f8FailRack = "rack-fail"
)

// f8Policies returns the LifecyclePolicy of F8, with the Job test and the runner test on each rack of new nodes.
func f8Policies() []client.Object {
	policy := &incidentv1alpha1.LifecyclePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: f8Policy},
		Spec: incidentv1alpha1.LifecyclePolicySpec{
			Rules: []incidentv1alpha1.LifecycleRule{{
				Name:    f8Rule,
				Trigger: incidentv1alpha1.LifecycleTriggerNewNode,
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{
						flowNode("f8"),
						{
							Kind:       incidentv1alpha1.RuleKindNode,
							Expression: "'" + f8RackLabel + "' in node.metadata.labels",
						},
					},
				},
				Tests: []incidentv1alpha1.ValidationTestReference{
					{Name: f8JobTestName},
					{Name: f8RunnerTestName},
				},
				GroupBy: f8RackLabel,
			}},
		},
	}

	return []client.Object{policy, f8JobTest(), f8RunnerTest()}
}

// f8ValidationTest returns a ValidationTest with the spec and the template.
func f8ValidationTest(
	name string,
	spec incidentv1alpha1.ValidationTestSpec,
	template map[string]any,
) *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	raw, err := json.Marshal(template)
	Expect(err).NotTo(HaveOccurred())

	spec.Template = &runtime.RawExtension{Raw: raw}

	return &incidentv1alpha1.ValidationTest{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
}

// f8JobTest returns the ValidationTest of f8JobTestName: a Job of the pause image, which passes at Complete.
func f8JobTest() *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	spec := incidentv1alpha1.ValidationTestSpec{
		SuccessCondition: &incidentv1alpha1.ConditionMatch{Type: "Complete", Status: metav1.ConditionTrue},
		FailureCondition: &incidentv1alpha1.ConditionMatch{Type: "Failed", Status: metav1.ConditionTrue},
	}

	return f8ValidationTest(f8JobTestName, spec, map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":    "test",
						"image":   framework.PauseImage,
						"command": []any{"/pause", "-v"},
					}},
				},
			},
		},
	})
}

// f8RunnerCategories are the categories of the template of the runner test.
func f8RunnerCategories() []any {
	return []any{map[string]any{
		"domain":  "communication",
		"variant": "nccl-loopback",
		"options": map[string]any{"thresholds": map[string]any{"busBandwidthGBps": "value >= 150"}},
	}}
}

// f8RunnerTest returns the ValidationTest of f8RunnerTestName, with batches of one node or more.
func f8RunnerTest() *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	spec := incidentv1alpha1.ValidationTestSpec{
		NodesPath:             "spec.target.nodeNames",
		SuccessCondition:      &incidentv1alpha1.ConditionMatch{Type: f8RunnerSucceeded, Status: metav1.ConditionTrue},
		FailureCondition:      &incidentv1alpha1.ConditionMatch{Type: f8RunnerFailed, Status: metav1.ConditionTrue},
		SupportsBatchingNodes: true,
		MinimumNodesPerBatch:  1,
		BatchFailurePolicy:    incidentv1alpha1.BatchFailurePolicyFail,
	}
	template := map[string]any{
		"apiVersion": f8RunnerGVK.GroupVersion().String(),
		"kind":       f8RunnerGVK.Kind,
		"spec":       map[string]any{"categories": f8RunnerCategories()},
	}

	return f8ValidationTest(f8RunnerTestName, spec, template)
}

// f8GateTaint returns the gate taint of the new nodes, from the flag of the controller-manager, as key=value:effect.
func f8GateTaint(ctx context.Context) corev1.Taint {
	GinkgoHelper()

	for _, flag := range []string{f8BatchPeriodFlag, f8ReadinessConfigFlag} {
		_, err := f.ControllerManagerFlag(ctx, flag)
		Expect(err).NotTo(HaveOccurred(), framework.EnvironmentHint)
	}

	value, err := f.ControllerManagerFlag(ctx, f8GateTaintFlag)
	Expect(err).NotTo(HaveOccurred(), framework.EnvironmentHint)

	keyValue, effect, found := strings.Cut(value, ":")
	Expect(found).To(BeTrue(), "the gate taint %q has no effect", value)

	key, taintValue, _ := strings.Cut(keyValue, "=")

	return corev1.Taint{
		Key:    key,
		Value:  taintValue,
		Effect: corev1.TaintEffect(effect),
	}
}

// f8CreateNewNode creates the gated KWOK node of the rack with the label of F8, and deletes it after the flow.
func f8CreateNewNode(ctx context.Context, nodeName, rack string, gate corev1.Taint, ready bool) {
	GinkgoHelper()

	node, err := framework.KWOKNode(nodeName)
	Expect(err).NotTo(HaveOccurred())

	node.Labels[flowLabel] = "f8"
	node.Labels[f8RackLabel] = rack
	node.Spec.Taints = append(node.Spec.Taints, gate)

	if ready {
		node.Labels[f8ReadyLabel] = "true"
	}

	Expect(f.Client.Create(ctx, node, client.FieldOwner(framework.FieldOwner))).To(Succeed())
	GinkgoWriter.Printf("Created the new node %s of %s\n", nodeName, rack)

	DeferCleanup(func(ctx context.Context) {
		validationRequests, err := f.ValidationRequestsOfNode(ctx, nodeName)
		Expect(err).NotTo(HaveOccurred())

		for _, validationRequest := range validationRequests {
			Expect(client.IgnoreNotFound(f.Client.Delete(ctx, &validationRequest))).To(Succeed())
		}

		Expect(f.DeleteNode(ctx, nodeName)).To(Succeed())
	})
}

// f8WaitForRackRequest waits until one ValidationRequest targets each node and no other node, and returns it.
// NVSentinel: tests/helpers/kube.go: WaitForValidationRequestForNodes
func f8WaitForRackRequest(ctx context.Context, nodeNames []string) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	var validationRequest incidentv1alpha1.ValidationRequest

	Eventually(ctx, func(g Gomega) {
		for _, nodeName := range nodeNames {
			validationRequests, err := f.ValidationRequestsOfNode(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(validationRequests).To(HaveLen(1), "the ValidationRequests of the node %s", nodeName)
			g.Expect(validationRequests[0].TargetNodeNames()).To(
				ConsistOf(nodeNames),
				"the ValidationRequest %s",
				validationRequests[0].Name,
			)

			validationRequest = validationRequests[0]
		}
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	GinkgoWriter.Printf("The ValidationRequest %s targets the new nodes %v\n", validationRequest.Name, nodeNames)

	return &validationRequest
}

// f8WaitForNewNodeCondition waits until the node has NewNodeValidated of the ValidationRequest, which matches matchers.
// NVSentinel: tests/helpers/kube.go: WaitForNodeConditionWithCheckName
func f8WaitForNewNodeCondition(
	ctx context.Context,
	nodeName string,
	validationRequestName string,
	matchers ...gomegatypes.GomegaMatcher,
) {
	GinkgoHelper()

	conditionMatchers := append(
		[]gomegatypes.GomegaMatcher{
			HaveField("Type", incidentv1alpha1.NodeConditionNewNodeValidated),
			HaveField("Message", HavePrefix("Request "+validationRequestName+": ")),
		},
		matchers...,
	)

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Status.Conditions).To(
			ContainElement(And(conditionMatchers...)),
			"the conditions of the node %s",
			nodeName,
		)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// f8CreateValidationRequest creates an on-demand ValidationRequest of the tests on the nodes, and returns its name.
func f8CreateValidationRequest(ctx context.Context, nodeNames []string, tests ...string) string {
	GinkgoHelper()

	validationRequest := &incidentv1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-f8-admin-"},
		Spec:       incidentv1alpha1.ValidationRequestSpec{Tests: tests, Trigger: incidentv1alpha1.ValidationTriggerOnDemand},
	}

	for _, nodeName := range nodeNames {
		target := incidentv1alpha1.ValidationTarget{Name: nodeName}
		validationRequest.Spec.Targets = append(validationRequest.Spec.Targets, target)
	}

	Expect(f.Client.Create(ctx, validationRequest, client.FieldOwner(framework.FieldOwner))).To(Succeed())
	GinkgoWriter.Printf("Created the ValidationRequest %s for the nodes %v\n", validationRequest.Name, nodeNames)

	return validationRequest.Name
}

// f8GetValidationRequest reads the ValidationRequest.
func f8GetValidationRequest(ctx context.Context, name string) (*incidentv1alpha1.ValidationRequest, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, validationRequest); err != nil {
		return nil, fmt.Errorf("failed to read the ValidationRequest %s: %w", name, err)
	}

	return validationRequest, nil
}

// f8WaitForPhase waits until the ValidationRequest has the phase, and returns it. Another end phase stops it at once.
func f8WaitForPhase(
	ctx context.Context,
	name string,
	phase incidentv1alpha1.ValidationPhase,
) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	var validationRequest *incidentv1alpha1.ValidationRequest

	Eventually(ctx, func(g Gomega) {
		var err error

		validationRequest, err = f8GetValidationRequest(ctx, name)
		g.Expect(err).NotTo(HaveOccurred())

		ended := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
			validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseFailed
		if ended && validationRequest.Status.Phase != phase {
			StopTrying(fmt.Sprintf(
				"the ValidationRequest %s ended with the phase %s, not %s: %s",
				name,
				validationRequest.Status.Phase,
				phase,
				f8DescribeRequest(validationRequest),
			)).Now()
		}

		g.Expect(validationRequest.Status.Phase).To(
			Equal(phase),
			"the ValidationRequest %s: %s",
			name,
			f8DescribeRequest(validationRequest),
		)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	return validationRequest
}

// f8DescribeRequest returns the status of the ValidationRequest as JSON, for the messages of the failures.
func f8DescribeRequest(validationRequest *incidentv1alpha1.ValidationRequest) string {
	status, err := json.Marshal(validationRequest.Status)
	if err != nil {
		return err.Error()
	}

	return string(status)
}

// f8RunnerResource waits until the ValidationRequest controls one resource of the test runner, and returns it.
func f8RunnerResource(ctx context.Context, validationRequestName string) *unstructured.Unstructured {
	GinkgoHelper()

	var controlled []unstructured.Unstructured

	Eventually(ctx, func(g Gomega) {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(f8RunnerGVK.GroupVersion().WithKind(f8RunnerGVK.Kind + "List"))
		g.Expect(f.Client.List(ctx, list, client.InNamespace(sharedtypes.ReleaseNamespace))).To(Succeed())

		controlled = nil

		for _, item := range list.Items {
			owner := metav1.GetControllerOf(&item)

			isControlled := owner != nil && owner.Kind == "ValidationRequest" && owner.Name == validationRequestName
			if isControlled {
				controlled = append(controlled, item)
			}
		}

		g.Expect(controlled).To(HaveLen(1), "the %s resources of the ValidationRequest %s", f8RunnerGVK.Kind,
			validationRequestName)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	return &controlled[0]
}

// f8CompleteRunnerResource sets the conditions of a run with the condition ended True, as the test runner does.
// NVSentinel: tests/helpers/nvcre_certification_monitor.go: FinishCertification
func f8CompleteRunnerResource(ctx context.Context, name, ended string) error {
	resource := &unstructured.Unstructured{}
	resource.SetGroupVersionKind(f8RunnerGVK)

	key := types.NamespacedName{Namespace: sharedtypes.ReleaseNamespace, Name: name}
	if err := f.Client.Get(ctx, key, resource); err != nil {
		return fmt.Errorf("failed to read the %s %s: %w", f8RunnerGVK.Kind, name, err)
	}

	base := resource.DeepCopy()
	lastTransitionTime := time.Now().UTC().Format(time.RFC3339)

	var conditions []any

	for _, conditionType := range []string{f8RunnerInProgress, f8RunnerSucceeded, f8RunnerFailed} {
		condition := map[string]any{
			"type":               conditionType,
			"status":             "False",
			"reason":             "NotApplicable",
			"message":            "",
			"lastTransitionTime": lastTransitionTime,
		}
		if conditionType == ended {
			condition["status"] = "True"
			condition["reason"] = "AllWorkflows" + ended
			condition["message"] = "The certification categories ended with the condition " + ended
		}

		conditions = append(conditions, condition)
	}

	if err := unstructured.SetNestedSlice(resource.Object, conditions, "status", "conditions"); err != nil {
		return fmt.Errorf("failed to set the conditions of the %s %s: %w", f8RunnerGVK.Kind, name, err)
	}

	if err := f.Client.Status().Patch(ctx, resource, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to write the status of the %s %s: %w", f8RunnerGVK.Kind, name, err)
	}

	return nil
}

// F8 is the flow of new nodes: the racks, the readiness, the tests of a rack, an admin's request, and the gate taint.
var _ = Describe("Flow F8: new nodes", func() {
	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest is automatically created for the new nodes
	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are blocked in validation-pending by the quarantine annotation
	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest has 3 test groups with correct node group membership
	// NVSentinel: tests/validation_request_test.go: TestValidationController: Certification is created for the NVCRE tests with correct node and category membership
	// NVSentinel: tests/validation_request_test.go: TestValidationController: ValidationRequest reaches Succeeded
	// NVSentinel: tests/validation_request_test.go: TestValidationController: Nodes are uncordoned and annotations and labels are removed
	It("validates each rack of new nodes, so a passed rack loses the gate taint and a failed rack keeps it",
		func(ctx SpecContext) {
			gate := f8GateTaint(ctx)

			suffix := utilrand.String(5)
			readyNodeName := "kwok-f8-" + suffix + "-pass-ready"
			waitingNodeName := "kwok-f8-" + suffix + "-pass-waiting"
			failNodeName := "kwok-f8-" + suffix + "-fail"
			passNodeNames := []string{readyNodeName, waitingNodeName}
			rackNodeNames := map[string][]string{f8PassRack: passNodeNames, f8FailRack: {failNodeName}}

			By("each rack of new nodes gets one ValidationRequest, which the condition NewNodeValidated names")

			f8CreateNewNode(ctx, readyNodeName, f8PassRack, gate, true)
			f8CreateNewNode(ctx, waitingNodeName, f8PassRack, gate, false)
			f8CreateNewNode(ctx, failNodeName, f8FailRack, gate, true)

			rackRequests := map[string]*incidentv1alpha1.ValidationRequest{}

			for rack, nodeNames := range rackNodeNames {
				validationRequest := f8WaitForRackRequest(ctx, nodeNames)
				rackRequests[rack] = validationRequest

				haveRuleAnnotation := HaveKeyWithValue(
					incidentv1alpha1.NewNodeRuleAnnotation,
					incidentv1alpha1.RuleName(f8Policy, f8Rule),
				)
				Expect(validationRequest.Annotations).To(haveRuleAnnotation, "the request of %s", rack)
				Expect(validationRequest.Spec.Trigger).To(
					Equal(incidentv1alpha1.ValidationTriggerNewNode),
					"the request of %s",
					rack,
				)
				Expect(validationRequest.Spec.Tests).To(
					Equal([]string{f8JobTestName, f8RunnerTestName}),
					"the request of %s",
					rack,
				)
				Expect(validationRequest.Spec.IncidentRef).To(BeNil(), "the request of %s has no Incident", rack)

				var ownerNames []string

				for _, owner := range validationRequest.OwnerReferences {
					Expect(owner.Kind).To(Equal("Node"), "the request of %s", rack)
					ownerNames = append(ownerNames, owner.Name)
				}

				Expect(ownerNames).To(ConsistOf(nodeNames), "the owners of the request of %s", rack)

				for _, nodeName := range nodeNames {
					f8WaitForNewNodeCondition(ctx, nodeName, validationRequest.Name)
				}
			}

			passRequestName := rackRequests[f8PassRack].Name
			failRequestName := rackRequests[f8FailRack].Name

			By("the request of a rack with a node that is not ready starts no test")

			f8WaitForPhase(ctx, passRequestName, incidentv1alpha1.ValidationPhasePending)

			Consistently(ctx, func(g Gomega) {
				validationRequest, err := f8GetValidationRequest(ctx, passRequestName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
				g.Expect(validationRequest.Status.TestGroups).To(BeEmpty())
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the tests of the rack start when the node gets the label of the readiness criterion")

			Expect(f.SetNodeLabels(ctx, waitingNodeName, map[string]string{f8ReadyLabel: "true"})).To(Succeed())

			Eventually(ctx, func(g Gomega) {
				validationRequest, err := f8GetValidationRequest(ctx, passRequestName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(validationRequest.Status.TestGroups).To(
					ContainElement(HaveField("Attempts", Not(BeEmpty()))),
					"the ValidationRequest %s: %s",
					passRequestName,
					f8DescribeRequest(validationRequest),
				)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			running := f8WaitForPhase(ctx, passRequestName, incidentv1alpha1.ValidationPhaseRunning)
			Expect(running.Status.TestGroups).To(
				ConsistOf(
					And(HaveField("Tests", []string{f8JobTestName}), HaveField("Nodes", []string{readyNodeName})),
					And(HaveField("Tests", []string{f8JobTestName}), HaveField("Nodes", []string{waitingNodeName})),
					And(HaveField("Tests", []string{f8RunnerTestName}), HaveField("Nodes", ConsistOf(passNodeNames))),
				),
				"one test group of the Job test for each node, and one of the runner test for the rack",
			)

			By("an admin's request on a node of the rack runs and succeeds while the request of the rack runs")

			adminRequestName := f8CreateValidationRequest(ctx, []string{readyNodeName}, f8JobTestName)

			adminRequest := f8WaitForPhase(ctx, adminRequestName, incidentv1alpha1.ValidationPhaseSucceeded)
			Expect(adminRequest.Status.Results).To(ConsistOf(And(
				HaveField("Target", readyNodeName),
				HaveField("Test", f8JobTestName),
				HaveField("Outcome", incidentv1alpha1.ValidationOutcomePassed),
			)))

			passRequest, err := f8GetValidationRequest(ctx, passRequestName)
			Expect(err).NotTo(HaveOccurred())
			Expect(passRequest.Status.Phase).To(
				Equal(incidentv1alpha1.ValidationPhaseRunning),
				"the ValidationRequest %s runs until its runner resource ends: %s",
				passRequestName,
				f8DescribeRequest(passRequest),
			)

			By("one resource of the test runner tests the rack with the template of the test, and passes")

			passResource := f8RunnerResource(ctx, passRequestName)

			nodeNames, _, err := unstructured.NestedStringSlice(passResource.Object, "spec", "target", "nodeNames")
			Expect(err).NotTo(HaveOccurred())
			Expect(nodeNames).To(
				ConsistOf(passNodeNames),
				"the %s %s tests the nodes of the rack",
				f8RunnerGVK.Kind,
				passResource.GetName(),
			)

			categories, _, err := unstructured.NestedSlice(passResource.Object, "spec", "categories")
			Expect(err).NotTo(HaveOccurred())
			Expect(categories).To(
				Equal(f8RunnerCategories()),
				"the %s %s has the categories of the template",
				f8RunnerGVK.Kind,
				passResource.GetName(),
			)

			Expect(f8CompleteRunnerResource(ctx, passResource.GetName(), f8RunnerSucceeded)).To(Succeed())

			By("the request of the rack succeeds, and its nodes lose the gate taint")

			succeeded := f8WaitForPhase(ctx, passRequestName, incidentv1alpha1.ValidationPhaseSucceeded)
			Expect(succeeded.Status.CompletionTime).NotTo(BeNil())

			for _, nodeName := range passNodeNames {
				for _, test := range []string{f8JobTestName, f8RunnerTestName} {
					Expect(succeeded.Status.Results).To(
						ContainElement(And(
							HaveField("Target", nodeName),
							HaveField("Test", test),
							HaveField("Outcome", incidentv1alpha1.ValidationOutcomePassed),
						)),
						"the result of %s on %s",
						test,
						nodeName,
					)
				}

				f8WaitForNewNodeCondition(
					ctx,
					nodeName,
					passRequestName,
					HaveField("Status", corev1.ConditionTrue),
					HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
				)

				node, err := f.GetNode(ctx, nodeName)
				Expect(err).NotTo(HaveOccurred())
				Expect(node.Spec.Taints).NotTo(ContainElement(gate))
			}

			waitForEvent(ctx, "ValidationRequest", succeeded.UID, corev1.EventTypeNormal, "Validated")

			By("the failed runner test of the other rack keeps the gate taint of its node")

			failResource := f8RunnerResource(ctx, failRequestName)
			Expect(f8CompleteRunnerResource(ctx, failResource.GetName(), f8RunnerFailed)).To(Succeed())

			f8WaitForNewNodeCondition(
				ctx,
				failNodeName,
				failRequestName,
				HaveField("Status", corev1.ConditionFalse),
				HaveField("Reason", incidentv1alpha1.ReasonFailed),
			)

			failNode, err := f.GetNode(ctx, failNodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(failNode.Spec.Taints).To(ContainElement(gate))

			failed := f8WaitForPhase(ctx, failRequestName, incidentv1alpha1.ValidationPhaseFailed)
			waitForEvent(ctx, "ValidationRequest", failed.UID, corev1.EventTypeWarning, "ValidationFailed")
		})
})
