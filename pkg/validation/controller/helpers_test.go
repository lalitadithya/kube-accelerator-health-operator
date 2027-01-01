package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// maxReconciles bounds the reconciles of a spec that runs a request to its end.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: maxReconcileIterations
const maxReconciles = 30

// testRunGVK is the kind of the custom resource of the test runner of the suite.
var testRunGVK = schema.GroupVersionKind{
	Group:   "tests.example.com",
	Version: "v1alpha1",
	Kind:    "TestRun",
}

// testRunResource is the resource of the custom resource of the test runner of the suite.
const testRunResource = "testruns"

// The test runner of the suite reports the outcome of a run with these conditions.
const (
	// conditionSucceeded is the condition of a run that passed.
	conditionSucceeded = "Succeeded"
	// conditionFailed is the condition of a run that failed.
	conditionFailed = "Failed"
)

// testObjectKinds are the kinds of the objects of the tests of the specs: the test objects, and the pods of the Jobs.
var testObjectKinds = []schema.GroupVersionKind{validationtests.JobGVK, validationtests.PodGVK, testRunGVK}

// quotaJobs is the object count quota of the Jobs of a namespace.
const quotaJobs corev1.ResourceName = "count/jobs.batch"

// testRunCRD returns the CRD of the test runner of the suite, with only the spec fields of the templates of the specs.
func testRunCRD() *apiextensionsv1.CustomResourceDefinition {
	preserveUnknownFields := ptr.To(true)
	stringArray := apiextensionsv1.JSONSchemaProps{
		Type:  "array",
		Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: &apiextensionsv1.JSONSchemaProps{Type: "string"}},
	}
	anyObject := apiextensionsv1.JSONSchemaProps{
		Type:                   "object",
		XPreserveUnknownFields: preserveUnknownFields,
	}

	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: testRunResource + "." + testRunGVK.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: testRunGVK.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   testRunResource,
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
							"spec": {
								Type: "object",
								Properties: map[string]apiextensionsv1.JSONSchemaProps{
									"image":   {Type: "string"},
									"command": stringArray,
									"env": {
										Type:  "array",
										Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: &anyObject},
									},
									"thresholds": anyObject,
									"target": {
										Type:       "object",
										Properties: map[string]apiextensionsv1.JSONSchemaProps{"nodeNames": stringArray},
									},
									"nodes": stringArray,
								},
							},
							"status": anyObject,
						},
					},
				},
			}},
		},
	}
}

// testOption sets a field of a ValidationTest.
type testOption func(*incidentv1alpha1.ValidationTestSpec)

// withRetries sets the retries of a test.
func withRetries(retries int32) testOption {
	return func(spec *incidentv1alpha1.ValidationTestSpec) { spec.Retries = retries }
}

// withTimeout sets the timeout of an attempt.
func withTimeout(timeout time.Duration) testOption {
	return func(spec *incidentv1alpha1.ValidationTestSpec) { spec.Timeout = &metav1.Duration{Duration: timeout} }
}

// withBatchMinimum sets the batch minimum of a test that supports batches, and the policy for a batch below it.
func withBatchMinimum(minimum int32, policy incidentv1alpha1.BatchFailurePolicy) testOption {
	return func(spec *incidentv1alpha1.ValidationTestSpec) {
		spec.SupportsBatchingNodes = true
		spec.MinimumNodesPerBatch = minimum
		spec.BatchFailurePolicy = policy
	}
}

// withBatchFailurePolicy sets the policy for a batch below the minimum number of nodes of a test.
func withBatchFailurePolicy(policy incidentv1alpha1.BatchFailurePolicy) testOption {
	return func(spec *incidentv1alpha1.ValidationTestSpec) { spec.BatchFailurePolicy = policy }
}

// withPassIf sets the passIf expression of a test.
func withPassIf(expression string) testOption {
	return func(spec *incidentv1alpha1.ValidationTestSpec) { spec.PassIf = expression }
}

// jobTest returns a ValidationTest with a Job template, which passes at Complete and fails at Failed.
func jobTest(name string, opts ...testOption) *incidentv1alpha1.ValidationTest {
	validationTest := newValidationTest(
		name,
		map[string]any{
			"apiVersion": "batch/v1",
			"kind":       "Job",
			"spec": map[string]any{
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{"name": "test", "image": "test-image:latest"}},
					},
				},
			},
		},
		opts...,
	)
	validationTest.Spec.SuccessCondition = &incidentv1alpha1.ConditionMatch{
		Type:   string(batchv1.JobComplete),
		Status: metav1.ConditionTrue,
	}
	validationTest.Spec.FailureCondition = &incidentv1alpha1.ConditionMatch{
		Type:   string(batchv1.JobFailed),
		Status: metav1.ConditionTrue,
	}

	return validationTest
}

// podTest returns a ValidationTest with a Pod template: a preflight check, which the validation controller cannot run.
func podTest(name string, opts ...testOption) *incidentv1alpha1.ValidationTest {
	return newValidationTest(
		name,
		map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"spec": map[string]any{
				"containers": []any{map[string]any{"name": "test", "image": "test-image:latest"}},
			},
		},
		opts...,
	)
}

// runnerTest returns a ValidationTest whose template is the custom resource of the test runner of the suite.
func runnerTest(name string, opts ...testOption) *incidentv1alpha1.ValidationTest {
	validationTest := newValidationTest(
		name,
		map[string]any{
			"apiVersion": testRunGVK.GroupVersion().String(),
			"kind":       testRunGVK.Kind,
			"spec":       map[string]any{"image": "test-image:latest"},
		},
		opts...,
	)
	validationTest.Spec.NodesPath = "spec.nodes"
	validationTest.Spec.SuccessCondition = &incidentv1alpha1.ConditionMatch{
		Type:   conditionSucceeded,
		Status: metav1.ConditionTrue,
	}
	validationTest.Spec.FailureCondition = &incidentv1alpha1.ConditionMatch{
		Type:   conditionFailed,
		Status: metav1.ConditionTrue,
	}

	return validationTest
}

// newValidationTest returns the ValidationTest name with template and the options opts.
func newValidationTest(name string, template map[string]any, opts ...testOption) *incidentv1alpha1.ValidationTest {
	raw, err := json.Marshal(template)
	Expect(err).NotTo(HaveOccurred())

	validationTest := &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       incidentv1alpha1.ValidationTestSpec{Template: &runtime.RawExtension{Raw: raw}},
	}

	for _, opt := range opts {
		opt(&validationTest.Spec)
	}

	return validationTest
}

// exitCodePassed is the exit code of a test container that passed.
const exitCodePassed = 0

// report is what a run of a test reports: the exit of its test container, or the status of a test runner resource.
type report struct {
	// exitCode is the exit code of the test container, or not 0 for the failure condition of a test runner.
	exitCode int32
	// message is the termination message of the test container, or the message of the condition of a test runner.
	message string
	// status are the fields of the status of a test runner resource next to its conditions.
	status map[string]any
}

var (
	// passed is a run that passed, with no result.
	passed = report{exitCode: exitCodePassed}
	// failed is a run that failed, with no result.
	failed = report{exitCode: 1}
)

// harness runs the validation controller on the requests of a spec, with the tests of the spec.
type harness struct {
	// suffix makes the names of the spec unique.
	suffix string
	// namespace is the namespace of the test objects: the namespace of the release, as in production.
	namespace string
	// tests are the ValidationTests of the spec.
	tests *validationtests.Tests
	// reconciler is the Reconciler that runs the reconciles of the harness.
	reconciler *Reconciler
	// holdDeletions keeps the deleted test objects in their foreground deletion, as a slow garbage collector does.
	holdDeletions bool
	// workers is the number of reconciles that the controller of startController runs at the same time, or 0 for one.
	workers int
	// liveReader wraps the live reader of the controller of startController, or is nil for the reader of the manager.
	liveReader func(client.Reader) client.Reader
	// cacheReader wraps the cache of the controller of startController, or is nil for the cache of the manager.
	cacheReader func(client.Reader) client.Reader
}

// newHarness loads the ValidationTests tests as the controller-manager does, and deletes the test objects at the end.
func newHarness(ctx context.Context, tests ...*incidentv1alpha1.ValidationTest) *harness {
	GinkgoHelper()

	harness := &harness{suffix: utilrand.String(6), namespace: sharedtypes.ReleaseNamespace}
	DeferCleanup(harness.deleteTestObjects)

	harness.tests = loadTests(ctx, tests...)
	harness.reconciler = NewReconciler(cached, informers, apiReader, harness.tests, harness.namespace, &readiness.Criteria{})

	return harness
}

// loadTests writes each test to a file of a folder, and loads the folder as the controller-manager does at its start.
func loadTests(ctx context.Context, tests ...*incidentv1alpha1.ValidationTest) *validationtests.Tests {
	GinkgoHelper()

	dir := GinkgoT().TempDir()

	for _, validationTest := range tests {
		file := validationTest.DeepCopy()
		file.SetGroupVersionKind(incidentv1alpha1.GroupVersion.WithKind("ValidationTest"))

		data, err := json.Marshal(file)
		Expect(err).NotTo(HaveOccurred())
		Expect(os.WriteFile(filepath.Join(dir, validationTest.Name+".json"), data, 0o600)).To(Succeed())
	}

	return loadFolder(ctx, dir)
}

// loadFolder loads the ValidationTests of the files of dir, as the controller-manager does at its start.
func loadFolder(ctx context.Context, dir string) *validationtests.Tests {
	GinkgoHelper()

	loaded, err := validationtests.Load(ctx, []string{dir})
	Expect(err).NotTo(HaveOccurred())

	tests, err := validationtests.NewTests(ctx, loaded, cached.RESTMapper())
	Expect(err).NotTo(HaveOccurred())

	return tests
}

// name returns a name of the spec that starts with prefix.
func (h *harness) name(prefix string) string {
	return prefix + "-" + h.suffix
}

// createNodes creates the Nodes nodeNames.
func (h *harness) createNodes(ctx context.Context, nodeNames ...string) {
	GinkgoHelper()

	for _, nodeName := range nodeNames {
		createNode(ctx, nodeName, nil)
	}
}

// createNode creates the Node nodeName with labels.
func createNode(ctx context.Context, nodeName string, labels map[string]string) {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: labels}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})
}

// setNodeLabel sets the label key of the Node nodeName to value, or removes it for an empty value.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: patchNodeLabel
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: removeNodeLabel
func setNodeLabel(ctx context.Context, nodeName, key, value string) {
	GinkgoHelper()

	label := any(value)
	if value == "" {
		label = nil
	}

	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]any{key: label}}})
	Expect(err).NotTo(HaveOccurred())

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	Expect(env.Client.Patch(ctx, node, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
}

// setNodeUnschedulable cordons the Node nodeName, or uncordons it for false.
func setNodeUnschedulable(ctx context.Context, nodeName string, unschedulable bool) {
	GinkgoHelper()

	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"unschedulable": unschedulable}})
	Expect(err).NotTo(HaveOccurred())

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	Expect(env.Client.Patch(ctx, node, client.RawPatch(types.MergePatchType, patch))).To(Succeed())
}

// createGPUResourceSlice creates a ResourceSlice of a GPU driver with one device on the Node nodeName.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: createGPUResourceSlice
func createGPUResourceSlice(ctx context.Context, nodeName string) {
	GinkgoHelper()

	resourceSlice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-" + nodeName},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   "gpu.nvidia.com",
			NodeName: &nodeName,
			Pool:     resourcev1.ResourcePool{Name: nodeName, ResourceSliceCount: 1},
			Devices:  []resourcev1.Device{{Name: "gpu-0"}},
		},
	}
	Expect(env.Client.Create(ctx, resourceSlice)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, resourceSlice))).To(Succeed())
	})
}

// loadCriteria writes the criteria to a ReadinessConfiguration file, and loads it as the controller-manager does.
func loadCriteria(criteria ...incidentv1alpha1.ReadinessCriterion) *readiness.Criteria {
	GinkgoHelper()

	config := &incidentv1alpha1.ReadinessConfiguration{
		Spec: incidentv1alpha1.ReadinessConfigurationSpec{Criteria: criteria},
	}
	config.SetGroupVersionKind(incidentv1alpha1.GroupVersion.WithKind("ReadinessConfiguration"))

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
func exampleTest(ctx context.Context, name string) *incidentv1alpha1.ValidationTest {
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

// deleteNode deletes the Node nodeName.
func deleteNode(ctx context.Context, nodeName string) {
	GinkgoHelper()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
}

// createRequest creates the ValidationRequest name, which runs tests on nodes.
func (h *harness) createRequest(ctx context.Context, name string, nodeNames []string, tests ...string) {
	GinkgoHelper()

	h.createRequestWith(ctx, name, nodeNames, "", tests...)
}

// createRequestWith creates the ValidationRequest name, which runs tests on nodes with the priority class.
func (h *harness) createRequestWith(
	ctx context.Context,
	name string,
	nodeNames []string,
	priorityClassName string,
	tests ...string,
) {
	GinkgoHelper()

	createRequestOf(ctx, name, nodeNames, incidentv1alpha1.ValidationRequestSpec{
		Tests:             tests,
		PriorityClassName: priorityClassName,
	})
}

// createRequestFor creates the ValidationRequest name with the trigger, which runs tests on nodes.
func (h *harness) createRequestFor(
	ctx context.Context,
	name string,
	trigger incidentv1alpha1.ValidationTrigger,
	nodeNames []string,
	tests ...string,
) {
	GinkgoHelper()

	createRequestOf(ctx, name, nodeNames, incidentv1alpha1.ValidationRequestSpec{Tests: tests, Trigger: trigger})
}

// createRequestOf creates the ValidationRequest name with spec and a target for each of nodeNames.
func createRequestOf(
	ctx context.Context,
	name string,
	nodeNames []string,
	spec incidentv1alpha1.ValidationRequestSpec,
) {
	GinkgoHelper()

	validationRequest := &incidentv1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}

	for _, nodeName := range nodeNames {
		target := incidentv1alpha1.ValidationTarget{Name: nodeName}
		validationRequest.Spec.Targets = append(validationRequest.Spec.Targets, target)
	}

	Expect(env.Client.Create(ctx, validationRequest)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, validationRequest))).To(Succeed())
	})
}

// get reads the ValidationRequest name from the API server. It returns an empty request when the request is gone.
func get(ctx context.Context, name string) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, validationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &incidentv1alpha1.ValidationRequest{}
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return validationRequest
}

// reconcileOnce reconciles the ValidationRequest name once the cache is in sync, and then collects the garbage.
func (h *harness) reconcileOnce(ctx context.Context, name string) error {
	GinkgoHelper()

	h.sync(ctx)

	_, err := h.reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})

	h.collectGarbage(ctx)

	return err
}

// reconciles runs count reconciles, which all succeed, and returns the ValidationRequest that they leave.
func (h *harness) reconciles(ctx context.Context, name string, count int) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	for range count {
		Expect(h.reconcileOnce(ctx, name)).To(Succeed())
	}

	return get(ctx, name)
}

// reconcileUntil runs reconciles until the request is in phase and a reconcile writes nothing.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: reconcileUntilPhase
func (h *harness) reconcileUntil(
	ctx context.Context,
	name string,
	phase incidentv1alpha1.ValidationPhase,
	reconcileLimit int,
) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	for range reconcileLimit {
		before := get(ctx, name).ResourceVersion

		Expect(h.reconcileOnce(ctx, name)).To(Succeed())

		validationRequest := get(ctx, name)

		inPhase := validationRequest.Status.Phase == phase
		unchanged := validationRequest.ResourceVersion == before

		if inPhase && unchanged {
			return validationRequest
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s did not reach the phase %s in %d reconciles", name, phase, reconcileLimit))

	return nil
}

// reconcileOn runs the steps of Reconcile on validationRequest, which can be older than the cache.
func (h *harness) reconcileOn(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
) (reconcile.Result, error) {
	GinkgoHelper()

	cacheBehind, err := h.reconciler.written.CacheBehind(ctx, validationRequest.Name, validationRequest.ResourceVersion)
	if err != nil {
		return reconcile.Result{}, err
	}

	skipped := cacheBehind || !h.reconciler.checkPreconditions(validationRequest)
	if skipped {
		return reconcile.Result{}, nil
	}

	decision, err := h.reconciler.decide(ctx, validationRequest)
	if err != nil {
		return reconcile.Result{}, err
	}

	status, requeueAfter, executeErr := h.reconciler.execute(ctx, decision)

	if err := h.reconciler.persist(ctx, validationRequest, status); err != nil {
		return reconcile.Result{}, errors.Join(err, executeErr)
	}

	return reconcile.Result{RequeueAfter: requeueAfter}, executeErr
}

// hasRunningAttempt reports whether a test group of validationRequest runs an attempt with a test object.
func hasRunningAttempt(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	for _, testGroup := range validationRequest.Status.TestGroups {
		isRunning := testGroup.Phase == incidentv1alpha1.ValidationPhaseRunning
		_, hasTestObject := lastAttempt(&testGroup)

		if isRunning && hasTestObject {
			return true
		}
	}

	return false
}

// run runs reconciles until the request name ends, and calls hooks between them.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: runValidationRequestTest
func (h *harness) run(
	ctx context.Context,
	name string,
	hooks ...func(context.Context, *incidentv1alpha1.ValidationRequest),
) *incidentv1alpha1.ValidationRequest {
	GinkgoHelper()

	hooksCalled := 0

	for range maxReconciles {
		Expect(h.reconcileOnce(ctx, name)).To(Succeed())

		validationRequest := get(ctx, name)
		if validationRequest.Name == "" {
			return validationRequest
		}

		switch validationRequest.Status.Phase {
		case incidentv1alpha1.ValidationPhaseSucceeded, incidentv1alpha1.ValidationPhaseFailed:
			validationRequest.Status = normalized(validationRequest.Status)

			return validationRequest
		case incidentv1alpha1.ValidationPhaseRunning:
			if len(hooks) > 0 && hasRunningAttempt(validationRequest) {
				hooks[min(hooksCalled, len(hooks)-1)](ctx, validationRequest)
				hooksCalled++
			}
		case "", incidentv1alpha1.ValidationPhasePending:
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s did not end in %d reconciles", name, maxReconciles))

	return nil
}

// finishing returns a hook of run that ends the running attempts of the request with runReport.
func (h *harness) finishing(runReport report) func(context.Context, *incidentv1alpha1.ValidationRequest) {
	return func(ctx context.Context, validationRequest *incidentv1alpha1.ValidationRequest) {
		h.finishRunning(ctx, validationRequest, runReport)
	}
}

// attempt returns the status of an attempt of testName with its test object objectName, the phase and the reason.
func (h *harness) attempt(
	testName string,
	objectName string,
	phase incidentv1alpha1.ValidationPhase,
	reason incidentv1alpha1.ValidationFailureReason,
) incidentv1alpha1.AttemptStatus {
	gvk := h.testOf(testName).GVK

	return incidentv1alpha1.AttemptStatus{
		ObjectName:       objectName,
		ObjectAPIVersion: gvk.GroupVersion().String(),
		ObjectKind:       gvk.Kind,
		Phase:            phase,
		FailureReason:    reason,
	}
}

// withFailedNodes returns attempt with the failed nodes.
func withFailedNodes(attempt incidentv1alpha1.AttemptStatus, nodeNames ...string) incidentv1alpha1.AttemptStatus {
	attempt.FailedNodes = nodeNames

	return attempt
}

// normalized returns status without its times, which differ in each run.
func normalized(status incidentv1alpha1.ValidationRequestStatus) incidentv1alpha1.ValidationRequestStatus {
	withoutTimes := *status.DeepCopy()
	withoutTimes.StartTime = nil
	withoutTimes.CompletionTime = nil

	for i := range withoutTimes.TestGroups {
		attempts := withoutTimes.TestGroups[i].Attempts
		for j := range attempts {
			attempts[j].StartTime = nil
			attempts[j].EndTime = nil
		}
	}

	for i := range withoutTimes.Conditions {
		withoutTimes.Conditions[i].LastTransitionTime = metav1.Time{}
	}

	return withoutTimes
}

// validated returns the condition Validated of a new request with status, reason and message, as normalized keeps it.
func validated(status metav1.ConditionStatus, reason, message string) []metav1.Condition {
	return []metav1.Condition{{
		Type:               incidentv1alpha1.ConditionValidated,
		Status:             status,
		ObservedGeneration: 1,
		Reason:             reason,
		Message:            message,
	}}
}

// group returns the test group of validationRequest that tests testName on nodeName.
func group(
	validationRequest *incidentv1alpha1.ValidationRequest,
	testName string,
	nodeName string,
) *incidentv1alpha1.TestGroupStatus {
	GinkgoHelper()

	for i := range validationRequest.Status.TestGroups {
		testGroup := &validationRequest.Status.TestGroups[i]

		testsOnlyTestName := len(testGroup.Tests) == 1 && testGroup.Tests[0] == testName
		if testsOnlyTestName && testGroup.Target == nodeName {
			return testGroup
		}
	}

	Fail(fmt.Sprintf("ValidationRequest %s has no test group of %s on %s", validationRequest.Name, testName, nodeName))

	return nil
}

// lastObject returns the name of the test object of the last attempt of testGroup.
func lastObject(testGroup *incidentv1alpha1.TestGroupStatus) string {
	GinkgoHelper()

	Expect(testGroup.Attempts).NotTo(BeEmpty())

	return testGroup.Attempts[len(testGroup.Attempts)-1].ObjectName
}

// countPhases counts the test groups of validationRequest in each phase.
func countPhases(validationRequest *incidentv1alpha1.ValidationRequest) map[incidentv1alpha1.ValidationPhase]int {
	counts := map[incidentv1alpha1.ValidationPhase]int{}
	for _, testGroup := range validationRequest.Status.TestGroups {
		counts[testGroup.Phase]++
	}

	return counts
}

// sync waits until the reconcile cache has the requests, the Nodes and the test objects of the harness namespace.
func (h *harness) sync(ctx context.Context) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		g.Expect(versions(ctx, g, informers, &incidentv1alpha1.ValidationRequestList{})).
			To(Equal(versions(ctx, g, env.Client, &incidentv1alpha1.ValidationRequestList{})))
		g.Expect(versions(ctx, g, informers, &corev1.NodeList{})).To(Equal(versions(ctx, g, env.Client, &corev1.NodeList{})))

		for _, gvk := range testObjectKinds {
			g.Expect(versions(ctx, g, informers, cachedListOf(gvk), client.InNamespace(h.namespace))).
				To(Equal(versions(ctx, g, env.Client, cachedListOf(gvk), client.InNamespace(h.namespace))),
					"the %s objects", gvk.Kind)
		}
	}).Should(Succeed())
}

// versions lists the objects of list with reader, and returns the resource version of each.
func versions(
	ctx context.Context,
	g Gomega,
	reader client.Reader,
	list client.ObjectList,
	opts ...client.ListOption,
) map[string]string {
	g.Expect(reader.List(ctx, list, opts...)).To(Succeed())

	found := map[string]string{}

	g.Expect(meta.EachListItem(list, func(item runtime.Object) error {
		object, ok := item.(client.Object)
		if !ok {
			return fmt.Errorf("%T is not a client.Object", item)
		}

		found[object.GetNamespace()+"/"+object.GetName()] = object.GetResourceVersion()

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

// cachedListOf returns an empty list of the objects of kind gvk, of the type that the cache keeps.
func cachedListOf(gvk schema.GroupVersionKind) client.ObjectList {
	switch gvk {
	case validationtests.JobGVK:
		return &batchv1.JobList{}
	case validationtests.PodGVK:
		return &corev1.PodList{}
	}

	return listOf(gvk)
}

// collectGarbage ends the test objects that the controller deleted, unless the spec holds the deletions.
func (h *harness) collectGarbage(ctx context.Context) {
	GinkgoHelper()

	if !h.holdDeletions {
		Expect(finishDeletions(ctx, h.namespace)).To(Succeed())
	}
}

// finishDeletions ends the deleted test objects of namespace, as the garbage collector and the kubelet do.
func finishDeletions(ctx context.Context, namespace string) error {
	for _, gvk := range testObjectKinds {
		list := listOf(gvk)
		if err := env.Client.List(ctx, list, client.InNamespace(namespace)); err != nil {
			return fmt.Errorf("failed to list the %s objects: %w", gvk.Kind, err)
		}

		for _, testObject := range list.Items {
			if err := finishDeletion(ctx, gvk, &testObject); err != nil {
				return fmt.Errorf("failed to end the deletion of %s %s: %w", gvk.Kind, testObject.GetName(), err)
			}
		}
	}

	return nil
}

// finishDeletion ends the deletion of testObject of the kind gvk, as the garbage collector and the kubelet do.
func finishDeletion(ctx context.Context, gvk schema.GroupVersionKind, testObject *unstructured.Unstructured) error {
	if testObject.GetDeletionTimestamp() == nil {
		return nil
	}

	if gvk == validationtests.JobGVK {
		namespace := client.InNamespace(testObject.GetNamespace())
		jobPods := client.MatchingLabels{batchv1.ControllerUidLabel: string(testObject.GetUID())}

		err := env.Client.DeleteAllOf(ctx, &corev1.Pod{}, namespace, jobPods, client.GracePeriodSeconds(0))
		if err != nil {
			return fmt.Errorf("failed to delete the pods of the Job: %w", err)
		}
	}

	if len(testObject.GetFinalizers()) > 0 {
		patch := client.MergeFrom(testObject.DeepCopy())
		testObject.SetFinalizers(nil)

		if err := client.IgnoreNotFound(env.Client.Patch(ctx, testObject, patch)); err != nil {
			return fmt.Errorf("failed to remove the finalizers: %w", err)
		}
	}

	if gvk == validationtests.PodGVK {
		err := env.Client.Delete(ctx, testObject, client.GracePeriodSeconds(0))
		if client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete the Pod: %w", err)
		}
	}

	return nil
}

// deleteTestObjects deletes the test objects of the spec, until no stale admission policy denies the deletion.
func (h *harness) deleteTestObjects(ctx context.Context) {
	GinkgoHelper()

	background := client.PropagationPolicy(metav1.DeletePropagationBackground)

	Eventually(func(g Gomega) {
		for _, gvk := range testObjectKinds {
			list := listOf(gvk)
			g.Expect(env.Client.List(ctx, list, client.InNamespace(h.namespace))).To(Succeed())

			for i := range list.Items {
				err := env.Client.Delete(ctx, &list.Items[i], client.GracePeriodSeconds(0), background)
				g.Expect(client.IgnoreNotFound(err)).To(Succeed())
			}
		}

		g.Expect(finishDeletions(ctx, h.namespace)).To(Succeed())
	}).Should(Succeed())
}

// testOf returns the loaded test named name.
func (h *harness) testOf(name string) *validationtests.Test {
	GinkgoHelper()

	validationTest, unsupported := h.tests.Get(name)
	Expect(unsupported).To(BeEmpty())

	return validationTest
}

// object reads the test object objectName of testName from the API server, and reports whether it exists.
func (h *harness) object(ctx context.Context, testName, objectName string) (*unstructured.Unstructured, bool) {
	GinkgoHelper()

	testObject := &unstructured.Unstructured{}
	testObject.SetGroupVersionKind(h.testOf(testName).GVK)

	err := env.Client.Get(ctx, types.NamespacedName{Namespace: h.namespace, Name: objectName}, testObject)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false
		}

		Expect(err).NotTo(HaveOccurred())
	}

	return testObject, true
}

// finishRunning ends the running attempts of validationRequest with runReport.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: updateObjectStatusForAllTestGroups
func (h *harness) finishRunning(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	runReport report,
) {
	GinkgoHelper()

	for _, testGroup := range validationRequest.Status.TestGroups {
		runningWithAttempt := testGroup.Phase == incidentv1alpha1.ValidationPhaseRunning && len(testGroup.Attempts) > 0
		if !runningWithAttempt {
			continue
		}

		attempt := testGroup.Attempts[len(testGroup.Attempts)-1]

		runningWithObject := attempt.Phase == incidentv1alpha1.ValidationPhaseRunning && attempt.ObjectName != ""
		if !runningWithObject {
			continue
		}

		h.finish(ctx, testGroup.Tests[0], attempt.ObjectName, runReport)
	}
}

// finish ends the run of the test object objectName of testName with runReport, unless the run already ended.
func (h *harness) finish(ctx context.Context, testName, objectName string, runReport report) {
	GinkgoHelper()

	key := types.NamespacedName{Namespace: h.namespace, Name: objectName}

	switch h.testOf(testName).Kind {
	case validationtests.KindJob:
		finishJob(ctx, key, runReport)
	case validationtests.KindRunner:
		finishTestRun(ctx, key, runReport)
	}
}

// finishJob runs the pod of the Job with runReport and ends the Job, as the Job controller and the kubelet do.
func finishJob(ctx context.Context, key types.NamespacedName, runReport report) {
	GinkgoHelper()

	job := &batchv1.Job{}

	err := env.Client.Get(ctx, key, job)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return
		}

		Expect(err).NotTo(HaveOccurred())
	}

	for _, condition := range job.Status.Conditions {
		endType := condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed

		ended := endType && condition.Status == corev1.ConditionTrue
		if ended {
			return
		}
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            job.Name + "-run",
			Namespace:       job.Namespace,
			Labels:          job.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, validationtests.JobGVK)},
		},
		Spec: *job.Spec.Template.Spec.DeepCopy(),
	}
	Expect(env.Client.Create(ctx, pod)).To(Succeed())
	endPod(ctx, pod, runReport)

	now := metav1.Now()
	job.Status.StartTime = &now

	if runReport.exitCode == exitCodePassed {
		job.Status.CompletionTime = &now
		job.Status.Succeeded = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{
				Type:               batchv1.JobSuccessCriteriaMet,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: now,
			},
			{
				Type:               batchv1.JobComplete,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: now,
			},
		}
	} else {
		job.Status.Failed = 1
		job.Status.Conditions = []batchv1.JobCondition{
			{
				Type:               batchv1.JobFailureTarget,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: now,
				Reason:             batchv1.JobReasonBackoffLimitExceeded,
			},
			{
				Type:               batchv1.JobFailed,
				Status:             corev1.ConditionTrue,
				LastTransitionTime: now,
				Reason:             batchv1.JobReasonBackoffLimitExceeded,
				Message:            "Job has reached the specified backoff limit",
			},
		}
	}

	Expect(env.Client.Status().Update(ctx, job)).To(Succeed())
}

// endPod ends the containers of pod as the kubelet does: the first exits with runReport, and the others with 0.
func endPod(ctx context.Context, pod *corev1.Pod, runReport report) {
	GinkgoHelper()

	pod.Status.Phase = corev1.PodSucceeded
	if runReport.exitCode != exitCodePassed {
		pod.Status.Phase = corev1.PodFailed
	}

	pod.Status.ContainerStatuses = nil

	for i, container := range pod.Spec.Containers {
		terminated := &corev1.ContainerStateTerminated{ExitCode: exitCodePassed, Reason: "Completed"}
		if i == 0 {
			terminated.ExitCode = runReport.exitCode
			terminated.Message = runReport.message

			if runReport.exitCode != exitCodePassed {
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

// finishTestRun reports runReport with a condition of the run, and the status fields of runReport.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: updateObjectStatus
func finishTestRun(ctx context.Context, key types.NamespacedName, runReport report) {
	GinkgoHelper()

	testRun := &unstructured.Unstructured{}
	testRun.SetGroupVersionKind(testRunGVK)

	err := env.Client.Get(ctx, key, testRun)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return
		}

		Expect(err).NotTo(HaveOccurred())
	}

	conditions, _, _ := unstructured.NestedSlice(testRun.Object, "status", "conditions")
	if len(conditions) > 0 {
		return
	}

	conditionType := conditionSucceeded
	if runReport.exitCode != exitCodePassed {
		conditionType = conditionFailed
	}

	now := metav1.Now()
	condition := map[string]any{
		"type":               conditionType,
		"status":             string(metav1.ConditionTrue),
		"reason":             "TestFinished",
		"message":            runReport.message,
		"lastTransitionTime": now.UTC().Format(time.RFC3339),
	}

	for field, value := range runReport.status {
		Expect(unstructured.SetNestedField(testRun.Object, value, "status", field)).To(Succeed())
	}

	Expect(unstructured.SetNestedSlice(testRun.Object, []any{condition}, "status", "conditions")).To(Succeed())
	Expect(env.Client.Status().Update(ctx, testRun)).To(Succeed())
}

// denyDeletion makes the API server deny the deletion of objectName of testName, until the returned function runs.
func (h *harness) denyDeletion(ctx context.Context, testName, objectName string) func(context.Context) {
	GinkgoHelper()

	gvk := h.testOf(testName).GVK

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
				Expression: fmt.Sprintf(
					"oldObject.metadata.namespace == '%s' && oldObject.metadata.name == '%s'",
					h.namespace,
					objectName,
				),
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

// limitJobs sets a quota of one Job on the test namespace until the spec ends, and waits until the quota applies.
func (h *harness) limitJobs(ctx context.Context) {
	GinkgoHelper()

	quota := &corev1.ResourceQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "jobs", Namespace: h.namespace},
		Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{quotaJobs: resource.MustParse("1")}},
	}
	Expect(env.Client.Create(ctx, quota)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, quota))).To(Succeed())
	})

	probe := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "quota-probe", Namespace: h.namespace},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "test", Image: "test-image:latest"}},
				},
			},
		},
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

	key := types.NamespacedName{Namespace: h.namespace, Name: "jobs"}

	Expect(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		quota := &corev1.ResourceQuota{}
		if err := env.Client.Get(ctx, key, quota); err != nil {
			return fmt.Errorf("failed to read the quota: %w", err)
		}

		quota.Status.Hard = corev1.ResourceList{quotaJobs: resource.MustParse("1")}
		quota.Status.Used = corev1.ResourceList{quotaJobs: *resource.NewQuantity(used, resource.DecimalSI)}

		if err := env.Client.Status().Update(ctx, quota); err != nil {
			return fmt.Errorf("failed to update the status of the quota: %w", err)
		}

		return nil
	})).To(Succeed())
}

// startController runs the validation controller with the readiness criteria in a manager with the RBAC of the chart.
func (h *harness) startController(ctx context.Context, criteria *readiness.Criteria) {
	GinkgoHelper()

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	options := env.ManagerOptions()
	options.Cache = healthcache.Options(policies, nil, criteria, nil)
	healthcache.AddTestObjects(&options.Cache, h.namespace, h.tests.RunnerKinds())
	options.Controller.MaxConcurrentReconciles = h.workers

	mgr, err := env.NewManager(options, serviceAccount)
	Expect(err).NotTo(HaveOccurred())
	Expect(healthcache.Setup(ctx, mgr.GetCache(), nil)).Error().NotTo(HaveOccurred())

	Expect(healthcache.SetupResourceSliceIndex(ctx, mgr.GetCache(), nil, criteria)).Error().NotTo(HaveOccurred())

	apiReader := mgr.GetAPIReader()
	if h.liveReader != nil {
		apiReader = h.liveReader(apiReader)
	}

	var testObjectCache client.Reader = mgr.GetCache()
	if h.cacheReader != nil {
		testObjectCache = h.cacheReader(testObjectCache)
	}

	reconciler := NewReconciler(mgr.GetClient(), testObjectCache, apiReader, h.tests, h.namespace, criteria)
	Expect(reconciler.SetupWithManager(ctx, mgr)).To(Succeed())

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

		wait.UntilWithContext(
			runCtx,
			func(ctx context.Context) {
				if err := finishDeletions(ctx, h.namespace); err != nil && ctx.Err() == nil {
					GinkgoLogr.Error(err, "Failed to end the deleted test objects")
				}
			},
			50*time.Millisecond,
		)
	}()

	DeferCleanup(func() {
		cancel()
		<-managerDone
		<-collectorDone
	})
}

// heldReadLimit is the longest wait of a read that heldReads holds.
const heldReadLimit = 5 * time.Second

// heldReads is a reader that holds each read of a test object of the named requests, until each request waits.
type heldReads struct {
	client.Reader

	// prefixes start the names of the test objects of the requests: the name of each request, and a dash.
	prefixes []string
	// mu guards held and most.
	mu sync.Mutex
	// held are the prefixes of the reads that wait now.
	held map[string]bool
	// most is the most prefixes whose reads waited at the same time.
	most int
	// opening closes opened once.
	opening sync.Once
	// opened closes when a read of each request waits.
	opened chan struct{}
}

// holdReads returns the reader that holds the reads of the test objects of the requests validationRequestNames.
func holdReads(validationRequestNames ...string) *heldReads {
	reads := &heldReads{
		held:   map[string]bool{},
		opened: make(chan struct{}),
	}

	for _, validationRequestName := range validationRequestNames {
		reads.prefixes = append(reads.prefixes, validationRequestName+"-")
	}

	return reads
}

// wrap returns the held reads on reader, as the reader of a controller.
func (h *heldReads) wrap(reader client.Reader) client.Reader {
	h.Reader = reader

	return h
}

// Get reads the object of key, after it holds a read of a test object of a named request.
func (h *heldReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	for _, prefix := range h.prefixes {
		if strings.HasPrefix(key.Name, prefix) {
			h.hold(ctx, prefix)

			break
		}
	}

	return h.Reader.Get(ctx, key, obj, opts...)
}

// hold waits until a read of each request waits, at most heldReadLimit.
func (h *heldReads) hold(ctx context.Context, prefix string) {
	h.mu.Lock()
	h.held[prefix] = true
	h.most = max(h.most, len(h.held))

	if len(h.held) == len(h.prefixes) {
		h.opening.Do(func() { close(h.opened) })
	}
	h.mu.Unlock()

	select {
	case <-h.opened:
	case <-time.After(heldReadLimit):
	case <-ctx.Done():
	}

	h.mu.Lock()
	delete(h.held, prefix)
	h.mu.Unlock()
}

// mostWaiting returns the most requests whose reads waited at the same time.
func (h *heldReads) mostWaiting() int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.most
}
