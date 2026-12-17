//go:build e2e

package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	authorizationv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The ValidationTests of the specs.
const (
	// smokeTestName is a Job test that sleeps 5 seconds and passes, as the test e2e-smoke-test of the Tilt values of
	// NVSentinel. It does not support batches of nodes.
	smokeTestName = "e2e-smoke-test"

	// runnerTestName is a test of the stand-in test runner, with the values of the test nccl-loopback of the NVCRE
	// values of NVSentinel.
	runnerTestName = "e2e-nccl-loopback"
)

// testImage is the image of the test pods. A real node pulls it from Docker Hub once. KWOK runs no image.
const testImage = "busybox:1.36"

// runnerGVK is the kind of the stand-in test runner. It has the shape of the Certification of NVCRE: the nodes of a run
// are at spec.target.nodeNames, and the conditions Succeeded and Failed give the outcome. The Tilt environment of
// NVSentinel installs the CRD of NVCRE, but not its controller. Here the specs install the CRD of the stand-in, and do
// the work of its controller.
var runnerGVK = schema.GroupVersionKind{Group: "e2e.accelerator-health.node.x-k8s.io", Version: "v1alpha1",
	Kind: "Certification"}

// runnerResource is the plural name of the stand-in test runner.
const runnerResource = "certifications"

// The conditions of the stand-in test runner, as the conditions of a Certification of NVCRE.
const (
	runnerInProgress = "InProgress"
	runnerSucceeded  = "Succeeded"
	runnerFailed     = "Failed"
)

// aggregateToLifecycle is the label of the ClusterRoles whose rules the chart gives to the lifecycle controller in its
// namespace. A test runner adds such a ClusterRole for its custom resource.
const aggregateToLifecycle = "accelerator-health.node.x-k8s.io/aggregate-to-lifecycle"

// validationTest returns a ValidationTest with the spec and the template.
func validationTest(name string, spec v1alpha1.ValidationTestSpec, template map[string]any) *v1alpha1.ValidationTest {
	GinkgoHelper()

	raw, err := json.Marshal(template)
	Expect(err).NotTo(HaveOccurred())

	spec.Template = &runtime.RawExtension{Raw: raw}

	return &v1alpha1.ValidationTest{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
}

// jobTest returns a ValidationTest that runs the shell script in a Job, as a test of the k8s-job-provider of
// NVSentinel. The core sets the node, the restart policy and the backoff limit of the Job.
func jobTest(name, script string) *v1alpha1.ValidationTest {
	GinkgoHelper()

	return validationTest(name, v1alpha1.ValidationTestSpec{}, map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": "test", "image": testImage, "command": []any{"sh", "-c", script}}},
		}}},
	})
}

// smokeTest returns the ValidationTest of e2e-smoke-test.
func smokeTest() *v1alpha1.ValidationTest {
	GinkgoHelper()

	return jobTest(smokeTestName, "sleep 5")
}

// runnerCategories are the categories of the template of runnerTest, as the category of the test nccl-loopback of
// NVSentinel. The core copies the template to each run, with the nodes of the run.
func runnerCategories() []any {
	return []any{map[string]any{
		"domain":  "communication",
		"variant": "nccl-loopback",
		"options": map[string]any{"thresholds": map[string]any{"busBandwidthGBps": "value >= 150"}},
	}}
}

// runnerTest returns the ValidationTest of e2e-nccl-loopback, which runs on the stand-in test runner. As the test
// nccl-loopback of NVSentinel, it supports batches of nodes, with at least one node in a batch.
func runnerTest() *v1alpha1.ValidationTest {
	GinkgoHelper()

	return validationTest(runnerTestName, v1alpha1.ValidationTestSpec{
		NodesPath:             "spec.target.nodeNames",
		SuccessCondition:      &v1alpha1.ConditionMatch{Type: runnerSucceeded, Status: metav1.ConditionTrue},
		FailureCondition:      &v1alpha1.ConditionMatch{Type: runnerFailed, Status: metav1.ConditionTrue},
		SupportsBatchingNodes: true,
		MinimumNodesPerBatch:  1,
		BatchFailurePolicy:    v1alpha1.BatchFailurePolicyFail,
	}, map[string]any{
		"apiVersion": runnerGVK.GroupVersion().String(),
		"kind":       runnerGVK.Kind,
		"spec":       map[string]any{"categories": runnerCategories()},
	})
}

// installCRD creates the CRD of a namespaced kind with no schema for its spec and its status. It first deletes the CRD
// of an earlier run, and then waits until the API server serves the kind. DeferCleanup deletes the CRD, and the API
// server deletes its custom resources with it.
func installCRD(ctx context.Context, gvk schema.GroupVersionKind, plural string) {
	GinkgoHelper()

	anything := apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true)}
	crd := toUnstructured(&apiextensionsv1.CustomResourceDefinition{
		TypeMeta: metav1.TypeMeta{APIVersion: apiextensionsv1.SchemeGroupVersion.String(),
			Kind: "CustomResourceDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: plural + "." + gvk.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: gvk.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: plural, Kind: gvk.Kind,
				ListKind: gvk.Kind + "List"},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    gvk.Version,
				Served:  true,
				Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{
					Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
				},
				Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
					Type:       "object",
					Properties: map[string]apiextensionsv1.JSONSchemaProps{"spec": anything, "status": anything},
				}},
			}},
		},
	})

	Expect(f.DeleteAndWait(ctx, crd.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, crd.DeepCopy(), client.FieldOwner(framework.FieldOwner))).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		Expect(f.DeleteAndWait(ctx, crd.DeepCopy())).To(Succeed())
	})

	Eventually(ctx, func(g Gomega) {
		established := crd.DeepCopy()
		g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(established), established)).To(Succeed())

		conditions, _, err := unstructured.NestedSlice(established.Object, "status", "conditions")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(conditions).To(ContainElement(And(HaveKeyWithValue("type", "Established"),
			HaveKeyWithValue("status", "True"))))
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed(),
		"the API server does not serve %s", gvk)
}

// allowLifecycle gives the lifecycle controller the rights on the custom resources of a test runner in its namespace,
// as a test runner does. It adds a ClusterRole with the label of the aggregation rule of the chart. Then it waits until
// the API server allows each verb to the service account of the lifecycle controller. DeferCleanup deletes the
// ClusterRole.
func allowLifecycle(ctx context.Context, gvk schema.GroupVersionKind, plural string) {
	GinkgoHelper()

	// The format: the controller creates a test resource with a server-side apply, which needs create and patch.
	verbs := []string{"get", "list", "watch", "create", "patch", "delete"}
	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-lifecycle-" + plural, Labels: map[string]string{
			aggregateToLifecycle: "true",
		}},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{gvk.Group}, Resources: []string{plural}, Verbs: verbs}},
	}

	Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	Expect(f.Client.Create(ctx, role.DeepCopy(), client.FieldOwner(framework.FieldOwner))).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		Expect(f.DeleteAndWait(ctx, role.DeepCopy())).To(Succeed())
	})

	deployment, err := f.Clientset.AppsV1().Deployments(framework.Namespace).Get(ctx, framework.Lifecycle,
		metav1.GetOptions{})
	Expect(err).NotTo(HaveOccurred())

	user := fmt.Sprintf("system:serviceaccount:%s:%s", framework.Namespace,
		deployment.Spec.Template.Spec.ServiceAccountName)

	for _, verb := range verbs {
		Eventually(ctx, func(g Gomega) {
			review := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
				User: user,
				ResourceAttributes: &authorizationv1.ResourceAttributes{Namespace: framework.Namespace, Verb: verb,
					Group: gvk.Group, Resource: plural},
			}}
			g.Expect(f.Client.Create(ctx, review)).To(Succeed())
			g.Expect(review.Status.Allowed).To(BeTrue(), "%s cannot %s %s: %s", user, verb, plural,
				review.Status.Reason)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
	}
}

// toUnstructured converts a typed object to an unstructured object, without its status. The scheme of the framework
// client does not have every API group, such as the group of the CRDs.
func toUnstructured(obj runtime.Object) *unstructured.Unstructured {
	GinkgoHelper()

	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	Expect(err).NotTo(HaveOccurred())

	u := &unstructured.Unstructured{Object: content}
	unstructured.RemoveNestedField(u.Object, "status")
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")

	return u
}

// createValidationRequest creates a ValidationRequest of a cluster admin, which runs the tests on the nodes, and
// returns its name. The cleanup of each node deletes the request.
func createValidationRequest(ctx context.Context, nodes []string, tests ...string) string {
	GinkgoHelper()

	request := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-validation-"},
		Spec:       v1alpha1.ValidationRequestSpec{Tests: tests, Trigger: v1alpha1.ValidationTriggerOnDemand},
	}

	for _, node := range nodes {
		request.Spec.Targets = append(request.Spec.Targets, v1alpha1.ValidationTarget{Name: node})
	}

	Expect(f.Client.Create(ctx, request, client.FieldOwner(framework.FieldOwner))).To(Succeed())
	GinkgoWriter.Printf("Created the ValidationRequest %s for the nodes %v\n", request.Name, nodes)

	return request.Name
}

// getValidationRequest reads the ValidationRequest.
func getValidationRequest(ctx context.Context, name string) (*v1alpha1.ValidationRequest, error) {
	request := &v1alpha1.ValidationRequest{}
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name}, request); err != nil {
		return nil, err
	}

	return request, nil
}

// waitForPhase waits until the ValidationRequest has the phase, and returns the request, as
// WaitForValidationRequestPhase of NVSentinel. It stops at once when the request ends with another phase.
func waitForPhase(ctx context.Context, name string, phase v1alpha1.ValidationPhase) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	var request *v1alpha1.ValidationRequest

	Eventually(ctx, func(g Gomega) {
		var err error

		request, err = getValidationRequest(ctx, name)
		g.Expect(err).NotTo(HaveOccurred())

		ended := request.Status.Phase == v1alpha1.ValidationPhaseSucceeded ||
			request.Status.Phase == v1alpha1.ValidationPhaseFailed
		if ended && request.Status.Phase != phase {
			StopTrying(fmt.Sprintf("the ValidationRequest %s ended with the phase %s, not %s: %s", name,
				request.Status.Phase, phase, describeRequest(request))).Now()
		}

		g.Expect(request.Status.Phase).To(Equal(phase), "the ValidationRequest %s: %s", name,
			describeRequest(request))
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

	return request
}

// describeRequest returns the status of the ValidationRequest as JSON, for the messages of the failures.
func describeRequest(request *v1alpha1.ValidationRequest) string {
	status, err := json.Marshal(request.Status)
	if err != nil {
		return err.Error()
	}

	return string(status)
}

// runnerResources returns the custom resources of the stand-in test runner that the ValidationRequest controls, as
// WaitForCertificationCount of NVSentinel finds the Certifications of a request.
func runnerResources(ctx context.Context, request string) ([]unstructured.Unstructured, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(runnerGVK.GroupVersion().WithKind(runnerGVK.Kind + "List"))

	if err := f.Client.List(ctx, list, client.InNamespace(framework.Namespace)); err != nil {
		return nil, fmt.Errorf("list the %s resources: %w", runnerGVK.Kind, err)
	}

	var found []unstructured.Unstructured

	for _, item := range list.Items {
		owner := metav1.GetControllerOf(&item)
		if owner != nil && owner.Kind == "ValidationRequest" && owner.Name == request {
			found = append(found, item)
		}
	}

	return found, nil
}

// completeRunnerResource does the work of the controller of the stand-in test runner, as FinishCertification of
// NVSentinel. It sets the conditions of a run that passed: Succeeded is True, and InProgress and Failed are False.
func completeRunnerResource(ctx context.Context, name string) error {
	resource := &unstructured.Unstructured{}
	resource.SetGroupVersionKind(runnerGVK)

	key := types.NamespacedName{Namespace: framework.Namespace, Name: name}
	if err := f.Client.Get(ctx, key, resource); err != nil {
		return fmt.Errorf("read the %s %s: %w", runnerGVK.Kind, name, err)
	}

	base := resource.DeepCopy()
	now := time.Now().UTC().Format(time.RFC3339)

	var conditions []any

	for _, conditionType := range []string{runnerInProgress, runnerSucceeded, runnerFailed} {
		condition := map[string]any{"type": conditionType, "status": "False", "reason": "NotApplicable",
			"message": "", "lastTransitionTime": now}
		if conditionType == runnerSucceeded {
			condition["status"] = "True"
			condition["reason"] = "AllWorkflowsSucceeded"
			condition["message"] = "All certification categories completed successfully"
		}

		conditions = append(conditions, condition)
	}

	if err := unstructured.SetNestedSlice(resource.Object, conditions, "status", "conditions"); err != nil {
		return fmt.Errorf("set the conditions of the %s %s: %w", runnerGVK.Kind, name, err)
	}

	if err := f.Client.Status().Patch(ctx, resource, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("write the status of the %s %s: %w", runnerGVK.Kind, name, err)
	}

	return nil
}
