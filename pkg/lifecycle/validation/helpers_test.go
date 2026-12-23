package validation

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// maxPasses bounds the passes of a spec that runs a request to its end, as maxReconcileIterations does in NVSentinel.
const maxPasses = 30

// testRunGVK is the kind of the custom resource of the test runner of the suite, in place of the TestJob of NVSentinel.
var testRunGVK = schema.GroupVersionKind{Group: "tests.example.com", Version: "v1alpha1", Kind: "TestRun"}

// The test runner of the suite reports the outcome of a run with these conditions.
const (
	// conditionSucceeded is the condition of a run that passed.
	conditionSucceeded = "Succeeded"
	// conditionFailed is the condition of a run that failed.
	conditionFailed = "Failed"
)

// testObjectKinds are the kinds of the test resources of the specs.
var testObjectKinds = []schema.GroupVersionKind{jobGVK, podGVK, testRunGVK}

// quotaJobs is the object count quota of the Jobs of a namespace.
const quotaJobs corev1.ResourceName = "count/jobs.batch"

// testRunCRD returns the CRD of the test runner of the suite, with only the spec fields of the templates of the specs.
func testRunCRD() *apiextensionsv1.CustomResourceDefinition {
	preserveUnknownFields := ptr.To(true)
	strings := apiextensionsv1.JSONSchemaProps{Type: "array",
		Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: &apiextensionsv1.JSONSchemaProps{Type: "string"}}}

	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "testruns.tests.example.com"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: testRunGVK.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "testruns",
				Singular: "testrun",
				Kind:     testRunGVK.Kind,
				ListKind: testRunGVK.Kind + "List",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    testRunGVK.Version,
				Served:  true,
				Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{
					Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
				},
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type: "object",
						Properties: map[string]apiextensionsv1.JSONSchemaProps{
							"spec": {Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{
								"image":   {Type: "string"},
								"command": strings,
								"env": {Type: "array", Items: &apiextensionsv1.JSONSchemaPropsOrArray{
									Schema: &apiextensionsv1.JSONSchemaProps{Type: "object",
										XPreserveUnknownFields: preserveUnknownFields}}},
								"thresholds": {Type: "object", XPreserveUnknownFields: preserveUnknownFields},
								"target": {Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{
									"nodeNames": strings}},
								"nodes": strings,
							}},
							"status": {Type: "object", XPreserveUnknownFields: preserveUnknownFields},
						},
					},
				},
			}},
		},
	}
}

// testOption sets a field of a ValidationTest.
type testOption func(*v1alpha1.ValidationTestSpec)

// withRetries sets the retries of a test.
func withRetries(retries int32) testOption {
	return func(spec *v1alpha1.ValidationTestSpec) { spec.Retries = retries }
}

// withTimeout sets the timeout of an attempt.
func withTimeout(timeout time.Duration) testOption {
	return func(spec *v1alpha1.ValidationTestSpec) { spec.Timeout = &metav1.Duration{Duration: timeout} }
}

// withBatchMinimum sets the batch minimum of a test that supports batches, and the policy for a batch below it.
func withBatchMinimum(minimum int32, policy v1alpha1.BatchFailurePolicy) testOption {
	return func(spec *v1alpha1.ValidationTestSpec) {
		spec.SupportsBatchingNodes = true
		spec.MinimumNodesPerBatch = minimum
		spec.BatchFailurePolicy = policy
	}
}

// withBatchFailurePolicy sets the policy for a batch below the minimum number of nodes of a test.
func withBatchFailurePolicy(policy v1alpha1.BatchFailurePolicy) testOption {
	return func(spec *v1alpha1.ValidationTestSpec) { spec.BatchFailurePolicy = policy }
}

// withPassIf sets the passIf expression of a test.
func withPassIf(expression string) testOption {
	return func(spec *v1alpha1.ValidationTestSpec) { spec.PassIf = expression }
}

// jobTest returns a ValidationTest with a Job template.
func jobTest(name string, opts ...testOption) *v1alpha1.ValidationTest {
	return validationTest(name, map[string]any{
		"apiVersion": "batch/v1",
		"kind":       "Job",
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{"name": "test", "image": "test-image:latest"}},
				},
			},
		},
	}, opts...)
}

// podTest returns a ValidationTest with a Pod template.
func podTest(name string, opts ...testOption) *v1alpha1.ValidationTest {
	return validationTest(name, map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"spec": map[string]any{
			"containers": []any{map[string]any{"name": "test", "image": "test-image:latest"}},
		},
	}, opts...)
}

// runnerTest returns a ValidationTest whose template is the custom resource of the test runner of the suite.
func runnerTest(name string, opts ...testOption) *v1alpha1.ValidationTest {
	vt := validationTest(name, map[string]any{
		"apiVersion": testRunGVK.GroupVersion().String(),
		"kind":       testRunGVK.Kind,
		"spec":       map[string]any{"image": "test-image:latest"},
	}, opts...)
	vt.Spec.NodesPath = "spec.nodes"
	vt.Spec.SuccessCondition = &v1alpha1.ConditionMatch{Type: conditionSucceeded, Status: metav1.ConditionTrue}
	vt.Spec.FailureCondition = &v1alpha1.ConditionMatch{Type: conditionFailed, Status: metav1.ConditionTrue}

	return vt
}

// validationTest returns the ValidationTest name with template and the options opts.
func validationTest(name string, template map[string]any, opts ...testOption) *v1alpha1.ValidationTest {
	raw, err := json.Marshal(template)
	Expect(err).NotTo(HaveOccurred())

	vt := &v1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ValidationTestSpec{Template: &runtime.RawExtension{Raw: raw}},
	}

	for _, opt := range opts {
		opt(&vt.Spec)
	}

	return vt
}

// report is what a run of a test reports: the exit code and the termination message of its test container.
type report struct {
	// exitCode is the exit code of the test container.
	exitCode int32
	// message is the termination message of the test container, or the message of the condition of a test runner.
	message string
}

var (
	// passed is a run that passed, with no result.
	passed = report{exitCode: exitCodePassed}
	// failed is a run that failed, with no result.
	failed = report{exitCode: 1}
)

// harness runs the validation controller on the requests of a spec, with the tests and the test namespace of the spec.
type harness struct {
	// suffix makes the names of the spec unique.
	suffix string
	// namespace is the namespace of the test resources.
	namespace string
	// tests are the ValidationTests of the spec.
	tests *Tests
	// r is the reconciler of the passes.
	r *Reconciler
	// holdDeletions keeps the deleted test resources in their foreground deletion, as a slow garbage collector does.
	holdDeletions bool
}

// newHarness creates a test namespace, and loads the ValidationTests tests as the controller-manager does.
func newHarness(ctx context.Context, tests ...*v1alpha1.ValidationTest) *harness {
	GinkgoHelper()

	h := &harness{suffix: utilrand.String(6)}
	h.namespace = h.name("validation")

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: h.namespace}}
	Expect(env.Client.Create(ctx, ns)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		h.deleteTestObjects(ctx)
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, ns))).To(Succeed())
	})

	h.tests = loadTests(ctx, tests...)
	h.r = NewReconciler(cached, env.Client, testObjects, h.tests, h.namespace, nil)

	return h
}

// loadTests writes each test to a file of a folder, and loads the folder as the controller-manager does at its start.
func loadTests(ctx context.Context, tests ...*v1alpha1.ValidationTest) *Tests {
	GinkgoHelper()

	dir := GinkgoT().TempDir()

	for _, vt := range tests {
		file := vt.DeepCopy()
		file.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("ValidationTest"))

		data, err := json.Marshal(file)
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(dir, vt.Name+".json"), data, 0o600)).To(Succeed())
	}

	return loadFolder(ctx, dir)
}

// loadFolder loads the ValidationTests of the files of dir, as the controller-manager does at its start.
func loadFolder(ctx context.Context, dir string) *Tests {
	GinkgoHelper()

	loaded, err := validationtests.Load(ctx, []string{dir})
	Expect(err).NotTo(HaveOccurred())

	tests, err := NewTests(ctx, loaded, cached.RESTMapper())
	Expect(err).NotTo(HaveOccurred())

	return tests
}

// name returns a name of the spec that starts with prefix.
func (h *harness) name(prefix string) string {
	return prefix + "-" + h.suffix
}

// createNodes creates the Nodes names.
func (h *harness) createNodes(ctx context.Context, names ...string) {
	GinkgoHelper()

	for _, name := range names {
		createNode(ctx, name, nil)
	}
}

// createNode creates the Node name with labels.
func createNode(ctx context.Context, name string, labels map[string]string) {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})
}

// setNodeLabel sets the label key of the Node name to value, or removes it for an empty value.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: patchNodeLabel
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: removeNodeLabel
func setNodeLabel(ctx context.Context, name, key, value string) {
	GinkgoHelper()

	label := any(value)
	if value == "" {
		label = nil
	}

	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]any{key: label}}})
	Expect(err).NotTo(HaveOccurred())
	Expect(env.Client.Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
		client.RawPatch(types.MergePatchType, patch))).To(Succeed())
}

// createGPUResourceSlice creates a ResourceSlice of the GPU driver of NVSentinel with one device on the Node name.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: createGPUResourceSlice
func createGPUResourceSlice(ctx context.Context, name string) {
	GinkgoHelper()

	resourceSlice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-" + name},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: &name,
			Pool:     resourcev1.ResourcePool{Name: name, ResourceSliceCount: 1},
			Devices:  []resourcev1.Device{{Name: "gpu-0"}},
		},
	}
	Expect(env.Client.Create(ctx, resourceSlice)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, resourceSlice))).To(Succeed())
	})
}

// loadCriteria writes the criteria to the file of a ReadinessConfiguration, and loads it as the controller-manager does.
func loadCriteria(criteria ...v1alpha1.ReadinessCriterion) *readiness.Criteria {
	GinkgoHelper()

	config := &v1alpha1.ReadinessConfiguration{Spec: v1alpha1.ReadinessConfigurationSpec{Criteria: criteria}}
	config.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("ReadinessConfiguration"))

	data, err := yaml.Marshal(config)
	Expect(err).NotTo(HaveOccurred())

	path := filepath.Join(GinkgoT().TempDir(), "readiness.yaml")
	Expect(os.WriteFile(path, data, 0o600)).To(Succeed())

	return loadCriteriaFile(path)
}

// loadCriteriaFile loads the readiness criteria of the file at path, as the controller-manager does at its start.
func loadCriteriaFile(path string) *readiness.Criteria {
	GinkgoHelper()

	criteria, err := readiness.Load(path)
	Expect(err).NotTo(HaveOccurred())

	return criteria
}

// createPriorityClass creates the PriorityClass name of the test pods, and deletes it at the end of the spec.
func createPriorityClass(ctx context.Context, name string) string {
	GinkgoHelper()

	class := &schedulingv1.PriorityClass{ObjectMeta: metav1.ObjectMeta{Name: name}, Value: 1000}
	Expect(env.Client.Create(ctx, class)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, class))).To(Succeed())
	})

	return name
}

// exampleTest returns the test name of the ConfigMap of examples/validationtest.yaml, loaded as at the start.
func exampleTest(ctx context.Context, name string) *v1alpha1.ValidationTest {
	GinkgoHelper()

	data, err := os.ReadFile(filepath.Join("..", "..", "..", "examples", "validationtest.yaml"))
	Expect(err).NotTo(HaveOccurred())

	configMap := &corev1.ConfigMap{}
	Expect(yaml.UnmarshalStrict(data, configMap)).To(Succeed())

	dir := GinkgoT().TempDir()
	for key, content := range configMap.Data {
		Expect(os.WriteFile(filepath.Join(dir, key), []byte(content), 0o600)).To(Succeed())
	}

	tests, err := validationtests.Load(ctx, []string{dir})
	Expect(err).NotTo(HaveOccurred())
	Expect(tests).To(HaveKey(name), "examples/validationtest.yaml has no ValidationTest %s", name)

	return tests[name]
}

// toleratesTaint reports whether one of tolerations tolerates taint.
func toleratesTaint(tolerations []corev1.Toleration, taint corev1.Taint) bool {
	for i := range tolerations {
		if tolerations[i].ToleratesTaint(GinkgoLogr, &taint, false) {
			return true
		}
	}

	return false
}

// deleteNode deletes the Node name.
func deleteNode(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}))).
		To(Succeed())
}

// createRequest creates the ValidationRequest name, which runs tests on nodes.
func (h *harness) createRequest(ctx context.Context, name string, nodes []string, tests ...string) {
	GinkgoHelper()

	h.createRequestWith(ctx, name, nodes, "", tests...)
}

// createRequestWith creates the ValidationRequest name, which runs tests on nodes with the priority class.
func (h *harness) createRequestWith(ctx context.Context, name string, nodes []string, priorityClassName string,
	tests ...string) {
	GinkgoHelper()

	createRequestOf(ctx, name, nodes, v1alpha1.ValidationRequestSpec{Tests: tests,
		PriorityClassName: priorityClassName})
}

// createRequestFor creates the ValidationRequest name with the trigger, which runs tests on nodes.
func (h *harness) createRequestFor(ctx context.Context, name string, trigger v1alpha1.ValidationTrigger,
	nodes []string, tests ...string) {
	GinkgoHelper()

	createRequestOf(ctx, name, nodes, v1alpha1.ValidationRequestSpec{Tests: tests, Trigger: trigger})
}

// createRequestOf creates the ValidationRequest name with spec and a target for each of nodes.
func createRequestOf(ctx context.Context, name string, nodes []string, spec v1alpha1.ValidationRequestSpec) {
	GinkgoHelper()

	vr := &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}

	for _, node := range nodes {
		vr.Spec.Targets = append(vr.Spec.Targets, v1alpha1.ValidationTarget{Name: node})
	}

	Expect(env.Client.Create(ctx, vr)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, vr))).To(Succeed())
	})
}

// get reads the ValidationRequest name from the API server. It returns an empty request when the request is gone.
func get(ctx context.Context, name string) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	vr := &v1alpha1.ValidationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, vr)
	if apierrors.IsNotFound(err) {
		return &v1alpha1.ValidationRequest{}
	}

	Expect(err).NotTo(HaveOccurred())

	return vr
}

// pass runs one pass on the ValidationRequest name once the cache is in sync, and then collects the garbage.
func (h *harness) pass(ctx context.Context, name string) error {
	GinkgoHelper()

	h.sync(ctx)

	_, err := h.r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})

	h.collectGarbage(ctx)

	return err
}

// passes runs n passes, which all succeed, and returns the ValidationRequest that they leave.
func (h *harness) passes(ctx context.Context, name string, n int) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	for range n {
		Expect(h.pass(ctx, name)).To(Succeed())
	}

	return get(ctx, name)
}

// passUntil runs passes until the request is in phase and a pass writes nothing, as reconcileUntilPhase does.
func (h *harness) passUntil(ctx context.Context, name string, phase v1alpha1.ValidationPhase,
	maxN int) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	for range maxN {
		before := get(ctx, name).ResourceVersion

		Expect(h.pass(ctx, name)).To(Succeed())

		if vr := get(ctx, name); vr.Status.Phase == phase && vr.ResourceVersion == before {
			return vr
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s did not reach the phase %s in %d passes", name, phase, maxN))

	return nil
}

// passOn runs the steps of Reconcile after the read of the request on vr, which can be older than the cache.
func (h *harness) passOn(ctx context.Context, vr *v1alpha1.ValidationRequest) (reconcile.Result, error) {
	GinkgoHelper()

	proceed, err := h.r.checkPreconditions(ctx, vr)
	if err != nil || !proceed {
		return reconcile.Result{}, err
	}

	decision, err := h.r.decide(ctx, vr)
	if err != nil {
		return reconcile.Result{}, err
	}

	if !equality.Semantic.DeepEqual(decision.request.Status, vr.Status) {
		return reconcile.Result{}, h.r.persistDecision(ctx, vr, decision)
	}

	status, requeueAfter, err := h.r.execute(ctx, decision)
	if err != nil {
		return reconcile.Result{}, err
	}

	if !equality.Semantic.DeepEqual(status, &vr.Status) {
		if err := h.r.persistCondition(ctx, vr, status); err != nil {
			return reconcile.Result{}, err
		}
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

// hasRunningAttempt reports whether a test group of vr runs an attempt with a test resource.
func hasRunningAttempt(vr *v1alpha1.ValidationRequest) bool {
	for _, g := range vr.Status.TestGroups {
		if g.Phase == v1alpha1.ValidationPhaseRunning && len(g.Attempts) > 0 &&
			g.Attempts[len(g.Attempts)-1].ObjectName != "" {
			return true
		}
	}

	return false
}

// run runs passes until the request name ends, as runValidationRequestTest does, and calls hooks between them.
func (h *harness) run(ctx context.Context, name string,
	hooks ...func(context.Context, *v1alpha1.ValidationRequest)) *v1alpha1.ValidationRequest {
	GinkgoHelper()

	hook := 0

	for range maxPasses {
		Expect(h.pass(ctx, name)).To(Succeed())

		vr := get(ctx, name)
		if vr.Name == "" {
			return vr
		}

		switch vr.Status.Phase {
		case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
			vr.Status = normalized(vr.Status)

			return vr
		case v1alpha1.ValidationPhaseRunning:
			if len(hooks) > 0 && hasRunningAttempt(vr) {
				hooks[min(hook, len(hooks)-1)](ctx, vr)
				hook++
			}
		case "", v1alpha1.ValidationPhasePending:
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s did not end in %d passes", name, maxPasses))

	return nil
}

// finishing returns a hook of run that ends the running attempts of the request with r.
func (h *harness) finishing(r report) func(context.Context, *v1alpha1.ValidationRequest) {
	return func(ctx context.Context, vr *v1alpha1.ValidationRequest) {
		h.finishRunning(ctx, vr, r)
	}
}

// attempt returns the status of an attempt of test with its test resource objectName, the phase and the reason.
func (h *harness) attempt(test, objectName string, phase v1alpha1.ValidationPhase,
	reason v1alpha1.ValidationFailureReason) v1alpha1.AttemptStatus {
	gvk := h.testOf(test).gvk

	return v1alpha1.AttemptStatus{ObjectName: objectName, ObjectAPIVersion: gvk.GroupVersion().String(),
		ObjectKind: gvk.Kind, Phase: phase, FailureReason: reason}
}

// withFailedNodes returns attempt with the failed nodes.
func withFailedNodes(attempt v1alpha1.AttemptStatus, nodes ...string) v1alpha1.AttemptStatus {
	attempt.FailedNodes = nodes

	return attempt
}

// normalized returns status without its times, which differ in each run.
func normalized(status v1alpha1.ValidationRequestStatus) v1alpha1.ValidationRequestStatus {
	s := *status.DeepCopy()
	s.StartTime = nil
	s.CompletionTime = nil

	for i := range s.TestGroups {
		for j := range s.TestGroups[i].Attempts {
			s.TestGroups[i].Attempts[j].StartTime = nil
			s.TestGroups[i].Attempts[j].EndTime = nil
		}
	}

	return s
}

// group returns the test group of vr that tests test on node.
func group(vr *v1alpha1.ValidationRequest, test, node string) *v1alpha1.TestGroupStatus {
	GinkgoHelper()

	for i := range vr.Status.TestGroups {
		g := &vr.Status.TestGroups[i]
		if len(g.Tests) == 1 && g.Tests[0] == test && g.Target == node {
			return g
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s has no test group of %s on %s", vr.Name, test, node))

	return nil
}

// lastObject returns the name of the test resource of the last attempt of g.
func lastObject(g *v1alpha1.TestGroupStatus) string {
	GinkgoHelper()

	Expect(g.Attempts).NotTo(BeEmpty())

	return g.Attempts[len(g.Attempts)-1].ObjectName
}

// countPhases counts the test groups of vr in each phase.
func countPhases(vr *v1alpha1.ValidationRequest) map[v1alpha1.ValidationPhase]int {
	counts := map[v1alpha1.ValidationPhase]int{}
	for _, g := range vr.Status.TestGroups {
		counts[g.Phase]++
	}

	return counts
}

// sync waits until the cache of the passes has the requests, the Nodes and the test resources of the API server.
func (h *harness) sync(ctx context.Context) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		g.Expect(versions(ctx, g, informers, &v1alpha1.ValidationRequestList{})).
			To(Equal(versions(ctx, g, env.Client, &v1alpha1.ValidationRequestList{})))
		g.Expect(versions(ctx, g, informers, &corev1.NodeList{})).
			To(Equal(versions(ctx, g, env.Client, &corev1.NodeList{})))

		for _, gvk := range h.tests.gvks() {
			g.Expect(versions(ctx, g, testObjects, listOf(gvk), client.InNamespace(h.namespace))).
				To(Equal(versions(ctx, g, env.Client, listOf(gvk), client.InNamespace(h.namespace))))
		}
	}).Should(Succeed())
}

// versions lists the objects of list with reader, and returns the resource version of each.
func versions(ctx context.Context, g Gomega, reader client.Reader, list client.ObjectList,
	opts ...client.ListOption) map[string]string {
	g.Expect(reader.List(ctx, list, opts...)).To(Succeed())

	found := map[string]string{}

	g.Expect(meta.EachListItem(list, func(obj runtime.Object) error {
		o, ok := obj.(client.Object)
		if !ok {
			return fmt.Errorf("%T is not a client.Object", obj)
		}

		found[o.GetNamespace()+"/"+o.GetName()] = o.GetResourceVersion()

		return nil
	})).To(Succeed())

	return found
}

// listOf returns an empty list of the objects of kind gvk.
func listOf(gvk schema.GroupVersionKind) *unstructured.UnstructuredList {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(gvk.GroupVersion().WithKind(gvk.Kind + "List"))

	return list
}

// collectGarbage ends the test resources that the controller deleted, unless the spec holds the deletions.
func (h *harness) collectGarbage(ctx context.Context) {
	GinkgoHelper()

	if !h.holdDeletions {
		Expect(finishDeletions(ctx, h.namespace)).To(Succeed())
	}
}

// finishDeletions ends the deleted test resources of namespace, as the garbage collector and the kubelet do.
func finishDeletions(ctx context.Context, namespace string) error {
	for _, gvk := range testObjectKinds {
		list := listOf(gvk)
		if err := env.Client.List(ctx, list, client.InNamespace(namespace)); err != nil {
			return err
		}

		for i := range list.Items {
			obj := &list.Items[i]
			if obj.GetDeletionTimestamp() == nil {
				continue
			}

			if gvk == jobGVK {
				if err := env.Client.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(namespace),
					client.MatchingLabels{batchv1.ControllerUidLabel: string(obj.GetUID())},
					client.GracePeriodSeconds(0)); err != nil {
					return err
				}
			}

			if len(obj.GetFinalizers()) > 0 {
				patch := client.MergeFrom(obj.DeepCopy())
				obj.SetFinalizers(nil)

				if err := client.IgnoreNotFound(env.Client.Patch(ctx, obj, patch)); err != nil {
					return err
				}
			}

			if gvk == podGVK {
				if err := client.IgnoreNotFound(env.Client.Delete(ctx, obj, client.GracePeriodSeconds(0))); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// deleteTestObjects deletes the test resources of the spec, until no stale admission policy denies the deletion.
func (h *harness) deleteTestObjects(ctx context.Context) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		for _, gvk := range testObjectKinds {
			list := listOf(gvk)
			g.Expect(env.Client.List(ctx, list, client.InNamespace(h.namespace))).To(Succeed())

			for i := range list.Items {
				g.Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &list.Items[i], client.GracePeriodSeconds(0),
					client.PropagationPolicy(metav1.DeletePropagationBackground)))).To(Succeed())
			}
		}

		g.Expect(finishDeletions(ctx, h.namespace)).To(Succeed())
	}).Should(Succeed())
}

// testOf returns the loaded test named name.
func (h *harness) testOf(name string) *test {
	GinkgoHelper()

	t, unsupported := h.tests.get(name)
	Expect(unsupported).To(BeEmpty())

	return t
}

// object reads the test resource objectName of test from the API server, and reports whether it exists.
func (h *harness) object(ctx context.Context, test, objectName string) (*unstructured.Unstructured, bool) {
	GinkgoHelper()

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(h.testOf(test).gvk)

	err := env.Client.Get(ctx, types.NamespacedName{Namespace: h.namespace, Name: objectName}, u)
	if apierrors.IsNotFound(err) {
		return nil, false
	}

	Expect(err).NotTo(HaveOccurred())

	return u, true
}

// finishRunning ends the running attempts of vr with r, as updateObjectStatusForAllTestGroups does in NVSentinel.
func (h *harness) finishRunning(ctx context.Context, vr *v1alpha1.ValidationRequest, r report) {
	GinkgoHelper()

	for _, g := range vr.Status.TestGroups {
		if g.Phase != v1alpha1.ValidationPhaseRunning || len(g.Attempts) == 0 {
			continue
		}

		attempt := g.Attempts[len(g.Attempts)-1]
		if attempt.Phase != v1alpha1.ValidationPhaseRunning || attempt.ObjectName == "" {
			continue
		}

		h.finish(ctx, g.Tests[0], attempt.ObjectName, r)
	}
}

// finish ends the run of the test resource objectName of test with r, unless the run already ended.
func (h *harness) finish(ctx context.Context, test, objectName string, r report) {
	GinkgoHelper()

	key := types.NamespacedName{Namespace: h.namespace, Name: objectName}

	switch h.testOf(test).kind {
	case kindJob:
		finishJob(ctx, key, r)
	case kindPod:
		finishPod(ctx, key, r)
	case kindRunner:
		finishTestRun(ctx, key, r)
	}
}

// finishJob creates the pod of the Job and ends it with r, and ends the Job, as the Job controller and the kubelet do.
func finishJob(ctx context.Context, key types.NamespacedName, r report) {
	GinkgoHelper()

	job := &batchv1.Job{}

	err := env.Client.Get(ctx, key, job)
	if apierrors.IsNotFound(err) {
		return
	}

	Expect(err).NotTo(HaveOccurred())

	if done, _ := jobFinished(job); done {
		return
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            job.Name + "-run",
			Namespace:       job.Namespace,
			Labels:          job.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, jobGVK)},
		},
		Spec: *job.Spec.Template.Spec.DeepCopy(),
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	endPod(ctx, pod, r)

	now := metav1.Now()
	job.Status.StartTime = &now

	if r.exitCode == exitCodePassed {
		job.Status.CompletionTime = &now
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue, LastTransitionTime: now},
			{Type: batchv1.JobComplete, Status: corev1.ConditionTrue, LastTransitionTime: now},
		}
	} else {
		job.Status.Failed = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, LastTransitionTime: now,
				Reason: batchv1.JobReasonBackoffLimitExceeded},
			{Type: batchv1.JobFailed, Status: corev1.ConditionTrue, LastTransitionTime: now,
				Reason: batchv1.JobReasonBackoffLimitExceeded, Message: "Job has reached the specified backoff limit"},
		}
	}

	Expect(env.Client.Status().Update(ctx, job)).To(Succeed())
}

// finishPod does what the kubelet does for a test Pod: it runs the pod and reports the exit of its test container.
func finishPod(ctx context.Context, key types.NamespacedName, r report) {
	GinkgoHelper()

	pod := &corev1.Pod{}

	err := env.Client.Get(ctx, key, pod)
	if apierrors.IsNotFound(err) {
		return
	}

	Expect(err).NotTo(HaveOccurred())

	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return
	}

	endPod(ctx, pod, r)
}

// endPod ends the containers of pod as the kubelet does: the first exits with r, and the others with 0.
func endPod(ctx context.Context, pod *corev1.Pod, r report) {
	GinkgoHelper()

	pod.Status.Phase = corev1.PodSucceeded
	if r.exitCode != exitCodePassed {
		pod.Status.Phase = corev1.PodFailed
	}

	pod.Status.ContainerStatuses = nil

	for i, container := range pod.Spec.Containers {
		terminated := &corev1.ContainerStateTerminated{ExitCode: exitCodePassed, Reason: "Completed"}
		if i == 0 {
			terminated.ExitCode = r.exitCode
			terminated.Message = r.message

			if r.exitCode != exitCodePassed {
				terminated.Reason = "Error"
			}
		}

		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name:  container.Name,
			Image: container.Image,
			State: corev1.ContainerState{Terminated: terminated},
		})
	}

	Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
}

// finishTestRun reports r with a condition of the run, as updateObjectStatus does for the TestJob in NVSentinel.
func finishTestRun(ctx context.Context, key types.NamespacedName, r report) {
	GinkgoHelper()

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testRunGVK)

	err := env.Client.Get(ctx, key, u)
	if apierrors.IsNotFound(err) {
		return
	}

	Expect(err).NotTo(HaveOccurred())

	if conditions, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions"); len(conditions) > 0 {
		return
	}

	conditionType := conditionSucceeded
	if r.exitCode != exitCodePassed {
		conditionType = conditionFailed
	}

	Expect(unstructured.SetNestedSlice(u.Object, []any{map[string]any{
		"type":               conditionType,
		"status":             string(metav1.ConditionTrue),
		"reason":             "TestFinished",
		"message":            r.message,
		"lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339),
	}}, "status", "conditions")).To(Succeed())
	Expect(env.Client.Status().Update(ctx, u)).To(Succeed())
}

// denyDeletion makes the API server deny the deletion of objectName of test, until the returned function runs.
func (h *harness) denyDeletion(ctx context.Context, test, objectName string) func(context.Context) {
	GinkgoHelper()

	gvk := h.testOf(test).gvk

	mapping, err := cached.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version)
	Expect(err).NotTo(HaveOccurred())

	name := "deny-deletion-" + objectName
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: ptr.To(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
						Rule: admissionregistrationv1.Rule{
							APIGroups:   []string{mapping.Resource.Group},
							APIVersions: []string{mapping.Resource.Version},
							Resources:   []string{mapping.Resource.Resource},
						},
					},
				}},
			},
			MatchConditions: []admissionregistrationv1.MatchCondition{{
				Name: "attempt",
				Expression: fmt.Sprintf("oldObject.metadata.namespace == '%s' && oldObject.metadata.name == '%s'",
					h.namespace, objectName),
			}},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "false",
				Message:    "the spec denies the deletion",
			}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}

	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	Expect(env.Client.Create(ctx, binding)).To(Succeed())

	remove := func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	}
	DeferCleanup(remove)

	probe := &unstructured.Unstructured{}
	probe.SetGroupVersionKind(gvk)
	probe.SetNamespace(h.namespace)
	probe.SetName(objectName)

	Eventually(func() error {
		return env.Client.Delete(ctx, probe.DeepCopy(), client.DryRunAll)
	}).Should(MatchError(ContainSubstring("the spec denies the deletion")))

	return func(ctx context.Context) {
		GinkgoHelper()

		remove(ctx)
		Eventually(func() error {
			return env.Client.Delete(ctx, probe.DeepCopy(), client.DryRunAll)
		}).Should(Succeed())
	}
}

// limitJobs sets an object count quota of one Job on the test namespace, and waits until the API server applies it.
func (h *harness) limitJobs(ctx context.Context) {
	GinkgoHelper()

	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "jobs", Namespace: h.namespace},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{quotaJobs: resource.MustParse("1")}},
	}
	Expect(env.Client.Create(ctx, quota)).To(Succeed())

	probe := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "quota-probe", Namespace: h.namespace},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "test", Image: "test-image:latest"}},
		}}},
	}

	h.setJobsUsed(ctx, 1)
	Eventually(func() error {
		return env.Client.Create(ctx, probe.DeepCopy(), client.DryRunAll)
	}).Should(MatchError(ContainSubstring("exceeded quota")))

	h.setJobsUsed(ctx, 0)
	Eventually(func() error {
		return env.Client.Create(ctx, probe.DeepCopy(), client.DryRunAll)
	}).Should(Succeed())
}

// setJobsUsed reports used Jobs in the usage of the quota of limitJobs, as the quota controller does.
func (h *harness) setJobsUsed(ctx context.Context, used int64) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		quota := &corev1.ResourceQuota{}
		if err := env.Client.Get(ctx, types.NamespacedName{Namespace: h.namespace, Name: "jobs"}, quota); err != nil {
			return err
		}

		quota.Status.Hard = corev1.ResourceList{quotaJobs: resource.MustParse("1")}
		quota.Status.Used = corev1.ResourceList{quotaJobs: *resource.NewQuantity(used, resource.DecimalSI)}

		return env.Client.Status().Update(ctx, quota)
	})).To(Succeed())
}

// startController runs the validation controller with the readiness criteria in a manager until the spec ends.
func (h *harness) startController(ctx context.Context, criteria *readiness.Criteria) {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, criteria, nil)

	mgr, err := ctrl.NewManager(env.Config, options)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).To(Succeed())

	Expect(healthcache.SetupResourceSliceIndex(ctx, mgr.GetCache(), nil, criteria)).To(Succeed())

	testOptions := healthcache.TestObjectOptions(h.namespace)
	testOptions.HTTPClient = mgr.GetHTTPClient()
	testOptions.Scheme = env.Scheme
	testOptions.Mapper = mgr.GetRESTMapper()
	managerTestObjects, err := cache.New(env.Config, testOptions)
	Expect(err).NotTo(HaveOccurred())
	Expect(mgr.Add(managerTestObjects)).To(Succeed())

	r := NewReconciler(mgr.GetClient(), mgr.GetAPIReader(), managerTestObjects, h.tests, h.namespace, criteria)
	Expect(r.SetupWithManager(ctx, mgr)).To(Succeed())

	runCtx, cancel := context.WithCancel(context.Background())
	managerDone := make(chan struct{})
	collectorDone := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(managerDone)

		Expect(mgr.Start(runCtx)).To(Succeed())
	}()

	go func() {
		defer close(collectorDone)

		wait.UntilWithContext(runCtx, func(ctx context.Context) {
			if err := finishDeletions(ctx, h.namespace); err != nil && ctx.Err() == nil {
				GinkgoLogr.Error(err, "Failed to end the deleted test resources")
			}
		}, 50*time.Millisecond)
	}()

	DeferCleanup(func() {
		cancel()
		<-managerDone
		<-collectorDone
	})
}
