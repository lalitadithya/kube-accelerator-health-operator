//go:build e2e

package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	gomegatypes "github.com/onsi/gomega/types"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The ValidationTests of the specs.
const (
	// smokeTestName is a Job test that sleeps 5 seconds and passes.
	smokeTestName = "e2e-smoke-test"

	// runnerTestName is a test of the stand-in test runner.
	runnerTestName = "e2e-nccl-loopback"
)

// testImage is the image of the test pods. A real node pulls it from Docker Hub once. KWOK runs no image.
const testImage = "busybox:1.36"

// runnerGVK is the kind of the stand-in test runner.
var runnerGVK = schema.GroupVersionKind{
	Group:   "e2e.accelerator-health.node.x-k8s.io",
	Version: "v1alpha1",
	Kind:    "Certification",
}

// The conditions of the stand-in test runner.
const (
	// runnerInProgress is the condition of a run that has not ended.
	runnerInProgress = "InProgress"
	// runnerSucceeded is the condition of a run that passed.
	runnerSucceeded = "Succeeded"
	// runnerFailed is the condition of a run that failed.
	runnerFailed = "Failed"
)

// aggregateToValidation is the label of the ClusterRoles that the chart aggregates for the validation controller.
const aggregateToValidation = "accelerator-health.node.x-k8s.io/aggregate-to-validation"

// The labels of the new nodes of the specs, and the flags of the controller-manager for the new nodes.
const (
	// newNodeLabel marks the new nodes of the specs, which the NewNode rule of newNodePolicy matches.
	newNodeLabel = framework.TestLabelPrefix + "new-node"
	// rackLabel groups the new nodes of the specs into the batches of their racks.
	rackLabel = framework.TestLabelPrefix + "rack"
	// readyLabel is the label that the readiness criterion of the Tiltfile reads.
	readyLabel = framework.TestLabelPrefix + "ready"
	// gateTaintFlag is the flag of the gate taint of the new nodes.
	gateTaintFlag = "--new-node-gate-taint"
	// batchPeriodFlag is the flag of the batch period of the new nodes.
	batchPeriodFlag = "--new-node-batch-period"
	// readinessConfigFlag is the flag of the file of the readiness criteria.
	readinessConfigFlag = "--readiness-config"
)

// validationTest returns a ValidationTest with the spec and the template.
func validationTest(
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

// jobTest returns a ValidationTest that runs the script in a Job.
func jobTest(name, script string) *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	return validationTest(name, incidentv1alpha1.ValidationTestSpec{}, map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":    "test",
						"image":   testImage,
						"command": []any{"sh", "-c", script},
					}},
				},
			},
		},
	})
}

// smokeTest returns the ValidationTest of e2e-smoke-test.
func smokeTest() *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	return jobTest(smokeTestName, "sleep 5")
}

// runnerCategories are the categories of the template of runnerTest.
func runnerCategories() []any {
	return []any{map[string]any{
		"domain":  "communication",
		"variant": "nccl-loopback",
		"options": map[string]any{"thresholds": map[string]any{"busBandwidthGBps": "value >= 150"}},
	}}
}

// runnerTest returns the ValidationTest of e2e-nccl-loopback, with batches of one node or more.
func runnerTest() *incidentv1alpha1.ValidationTest {
	GinkgoHelper()

	spec := incidentv1alpha1.ValidationTestSpec{
		NodesPath:             "spec.target.nodeNames",
		SuccessCondition:      &incidentv1alpha1.ConditionMatch{Type: runnerSucceeded, Status: metav1.ConditionTrue},
		FailureCondition:      &incidentv1alpha1.ConditionMatch{Type: runnerFailed, Status: metav1.ConditionTrue},
		SupportsBatchingNodes: true,
		MinimumNodesPerBatch:  1,
		BatchFailurePolicy:    incidentv1alpha1.BatchFailurePolicyFail,
	}
	template := map[string]any{
		"apiVersion": runnerGVK.GroupVersion().String(),
		"kind":       runnerGVK.Kind,
		"spec":       map[string]any{"categories": runnerCategories()},
	}

	return validationTest(runnerTestName, spec, template)
}

// allowValidation gives the validation controller the rights on the kind in its namespace, as a test runner does.
func allowValidation(ctx context.Context, gvk schema.GroupVersionKind) {
	GinkgoHelper()

	resource, _ := meta.UnsafeGuessKindToResource(gvk)
	plural := resource.Resource
	verbs := []string{"get", "create", "patch", "delete"}
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "e2e-validation-" + plural,
			Labels: map[string]string{aggregateToValidation: "true"},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{gvk.Group},
			Resources: []string{plural},
			Verbs:     verbs,
		}},
	}

	Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, role.DeepCopy(), client.FieldOwner(framework.FieldOwner))).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	})

	user := fmt.Sprintf(
		"system:serviceaccount:%s:%s",
		framework.Namespace,
		framework.ServiceAccountOf(framework.Validation),
	)

	for _, verb := range verbs {
		Eventually(ctx, func(g Gomega) {
			review := &authorizationv1.SubjectAccessReview{
				Spec: authorizationv1.SubjectAccessReviewSpec{
					User: user,
					ResourceAttributes: &authorizationv1.ResourceAttributes{
						Namespace: framework.Namespace,
						Verb:      verb,
						Group:     gvk.Group,
						Resource:  plural,
					},
				},
			}
			g.Expect(f.Client.Create(ctx, review)).To(Succeed())
			g.Expect(review.Status.Allowed).To(BeTrue(), "%s cannot %s %s: %s", user, verb, plural, review.Status.Reason)
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	}
}

// createValidationRequest creates an on-demand ValidationRequest of the tests on the nodes, and returns its name.
func createValidationRequest(ctx context.Context, nodeNames []string, tests ...string) string {
	GinkgoHelper()

	validationRequest := &incidentv1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-validation-"},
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

// getValidationRequest reads the ValidationRequest.
func getValidationRequest(ctx context.Context, name string) (*incidentv1alpha1.ValidationRequest, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, validationRequest); err != nil {
		return nil, fmt.Errorf("failed to read the ValidationRequest %s: %w", name, err)
	}

	return validationRequest, nil
}

// waitForPhase waits until the ValidationRequest has the phase, and returns it. Another end phase stops it at once.
func waitForPhase(
	ctx context.Context,
	name string,
	phase incidentv1alpha1.ValidationPhase,
) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	var validationRequest *incidentv1alpha1.ValidationRequest

	Eventually(ctx, func(g Gomega) {
		var err error

		validationRequest, err = getValidationRequest(ctx, name)
		g.Expect(err).NotTo(HaveOccurred())

		ended := validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseSucceeded ||
			validationRequest.Status.Phase == incidentv1alpha1.ValidationPhaseFailed
		if ended && validationRequest.Status.Phase != phase {
			StopTrying(fmt.Sprintf(
				"the ValidationRequest %s ended with the phase %s, not %s: %s",
				name,
				validationRequest.Status.Phase,
				phase,
				describeRequest(validationRequest),
			)).Now()
		}

		g.Expect(validationRequest.Status.Phase).To(
			Equal(phase),
			"the ValidationRequest %s: %s",
			name,
			describeRequest(validationRequest),
		)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	return validationRequest
}

// describeRequest returns the status of the ValidationRequest as JSON, for the messages of the failures.
func describeRequest(validationRequest *incidentv1alpha1.ValidationRequest) string {
	status, err := json.Marshal(validationRequest.Status)
	if err != nil {
		return err.Error()
	}

	return string(status)
}

// runnerResources returns the resources of the stand-in test runner that the ValidationRequest controls.
func runnerResources(ctx context.Context, validationRequestName string) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(runnerGVK.GroupVersion().WithKind(runnerGVK.Kind + "List"))

	if err := f.Client.List(ctx, list, client.InNamespace(framework.Namespace)); err != nil {
		return nil, fmt.Errorf("failed to list the %s resources: %w", runnerGVK.Kind, err)
	}

	var controlled []unstructured.Unstructured

	for _, item := range list.Items {
		owner := metav1.GetControllerOf(&item)

		isControlled := owner != nil && owner.Kind == "ValidationRequest" && owner.Name == validationRequestName
		if isControlled {
			controlled = append(controlled, item)
		}
	}

	return controlled, nil
}

// completeRunnerResource sets the conditions of a run with the condition ended True.
// NVSentinel: tests/helpers/nvcre_certification_monitor.go: FinishCertification
func completeRunnerResource(ctx context.Context, name, ended string) error {
	resource := &unstructured.Unstructured{}
	resource.SetGroupVersionKind(runnerGVK)

	key := types.NamespacedName{Namespace: framework.Namespace, Name: name}
	if err := f.Client.Get(ctx, key, resource); err != nil {
		return fmt.Errorf("failed to read the %s %s: %w", runnerGVK.Kind, name, err)
	}

	base := resource.DeepCopy()
	now := time.Now().UTC()
	lastTransitionTime := now.Format(time.RFC3339)

	var conditions []any

	for _, conditionType := range []string{runnerInProgress, runnerSucceeded, runnerFailed} {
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
		return fmt.Errorf("failed to set the conditions of the %s %s: %w", runnerGVK.Kind, name, err)
	}

	if err := f.Client.Status().Patch(ctx, resource, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("failed to write the status of the %s %s: %w", runnerGVK.Kind, name, err)
	}

	return nil
}

// createNewNode creates the gated KWOK node nodeName of the rack, with readyLabel when ready, and deletes it after.
func createNewNode(ctx context.Context, nodeName, rack string, gate corev1.Taint, ready bool) {
	GinkgoHelper()

	node, err := framework.KWOKNode(nodeName)
	Expect(err).NotTo(HaveOccurred())

	node.Labels[newNodeLabel] = "true"
	node.Labels[rackLabel] = rack
	node.Spec.Taints = append(node.Spec.Taints, gate)

	if ready {
		node.Labels[readyLabel] = "true"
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

// waitForNewNodeRequest waits until one ValidationRequest targets each of the nodes and no other node, and returns it.
// NVSentinel: tests/helpers/kube.go: WaitForValidationRequestForNodes
func waitForNewNodeRequest(ctx context.Context, nodeNames []string) *incidentv1alpha1.ValidationRequest {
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

// waitForNewNodeCondition waits until the node has NewNodeValidated of the ValidationRequest, which matches matchers.
// NVSentinel: tests/helpers/kube.go: WaitForNodeConditionWithCheckName
func waitForNewNodeCondition(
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

// gateTaint returns the gate taint of the new nodes, from the flag of the controller-manager, as key=value:effect.
func gateTaint(ctx context.Context) corev1.Taint {
	GinkgoHelper()

	for _, flag := range []string{batchPeriodFlag, readinessConfigFlag} {
		_, err := f.ControllerManagerFlag(ctx, flag)
		Expect(err).NotTo(HaveOccurred(), framework.EnvironmentHint)
	}

	value, err := f.ControllerManagerFlag(ctx, gateTaintFlag)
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
