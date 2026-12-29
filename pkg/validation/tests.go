package validation

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// templateKind is what runs the template of a ValidationTest.
type templateKind int

const (
	// kindRunner is the custom resource of a Kubernetes-native test runner.
	kindRunner templateKind = iota
	// kindJob is a batch/v1 Job, which the controller runs.
	kindJob
)

var (
	// jobGVK is the kind of a Job template.
	jobGVK = batchv1.SchemeGroupVersion.WithKind("Job")
	// podGVK is the kind of a Pod template, which only a Preflight rule runs.
	podGVK = corev1.SchemeGroupVersion.WithKind("Pod")
)

// test is a ValidationTest as the controller runs it, with the fields of a test and of a test provider.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TestConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ProviderConfig
type test struct {
	// name is the name of the ValidationTest.
	name string
	// spec is the spec of the ValidationTest.
	spec incidentv1alpha1.ValidationTestSpec
	// template is the test object of a run.
	template *unstructured.Unstructured
	// gvk is the kind of the template.
	gvk schema.GroupVersionKind
	// kind is what runs the template.
	kind templateKind
	// nodesPath is spec.nodesPath, split at the dots.
	nodesPath []string
	// passIf is the compiled passIf expression of a runner test, or nil for none.
	passIf *celrule.PassIfRule
	// unsupported says why the controller cannot run the test, and is empty for a test that it can run.
	unsupported string
}

// Tests holds the ValidationTests that the controller-manager read when it started, as the controller runs them.
// NVSentinel: lifecycle-manager/pkg/config/config.go: Config
type Tests struct {
	// tests are the tests by name.
	tests map[string]*test
}

// NewTests prepares the tests of validationTests, and fails for a template or a passIf expression that is not correct.
// NVSentinel: lifecycle-manager/pkg/config/config.go: loadTemplates
func NewTests(
	ctx context.Context,
	validationTests map[string]*incidentv1alpha1.ValidationTest,
	mapper meta.RESTMapper,
) (*Tests, error) {
	tests := &Tests{tests: map[string]*test{}}

	for _, name := range slices.Sorted(maps.Keys(validationTests)) {
		validationTest, err := newTest(validationTests[name], mapper)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize ValidationTest %s: %w", name, err)
		}

		if validationTest.unsupported != "" {
			logger := klog.FromContext(ctx)
			logger.Info("The validation controller cannot run a ValidationTest; a request that names it fails it",
				"test", validationTest.name,
				"reason", validationTest.unsupported)
		}

		tests.tests[name] = validationTest
	}

	return tests, nil
}

// newTest prepares validationTest: it compiles its passIf expression and reads its template.
func newTest(validationTest *incidentv1alpha1.ValidationTest, mapper meta.RESTMapper) (*test, error) {
	loaded := &test{name: validationTest.Name, spec: validationTest.Spec}

	if loaded.spec.PassIf != "" {
		passIf, err := celrule.NewPassIfRule(loaded.spec.PassIf)
		if err != nil {
			return nil, fmt.Errorf("failed to compile passIf: %w", err)
		}

		loaded.passIf = passIf
	}

	if loaded.spec.Plugin != "" {
		loaded.unsupported = fmt.Sprintf(
			"the test needs the plugin %s, and the validation controller calls no plugin yet",
			loaded.spec.Plugin,
		)

		return loaded, nil
	}

	if err := loaded.readTemplate(mapper); err != nil {
		return nil, fmt.Errorf("failed to read the template: %w", err)
	}

	batchOfJob := loaded.kind == kindJob && loaded.spec.SupportsBatchingNodes
	if batchOfJob {
		loaded.unsupported = "a Job runs on one node, so the test cannot run on a batch of nodes"
	}

	return loaded, nil
}

// readTemplate reads the template of the test, which the controller-manager decoded strictly, and finds its kind.
func (t *test) readTemplate(mapper meta.RESTMapper) error {
	t.template = &unstructured.Unstructured{}
	if err := t.template.UnmarshalJSON(t.spec.Template.Raw); err != nil {
		return fmt.Errorf("failed to decode the template: %w", err)
	}

	t.gvk = t.template.GroupVersionKind()

	switch t.gvk {
	case jobGVK:
		t.kind = kindJob
	case podGVK:
		t.unsupported = "the template is a Pod, which only a Preflight rule runs, as a check in the pods of a workload"
	default:
		t.kind = kindRunner

		if err := t.readRunner(mapper); err != nil {
			return fmt.Errorf("failed to check the resource of the test runner: %w", err)
		}
	}

	return nil
}

// readRunner checks the kind of a runner test, unsupported when not served in a namespace, and splits nodesPath.
func (t *test) readRunner(mapper meta.RESTMapper) error {
	mapping, err := mapper.RESTMapping(t.gvk.GroupKind(), t.gvk.Version)
	if meta.IsNoMatchError(err) {
		t.unsupported = fmt.Sprintf("the API server does not serve %s", t.gvk)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to find the resource of %s: %w", t.gvk, err)
	}

	if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
		t.unsupported = fmt.Sprintf(
			"%s is cluster-scoped, and the validation controller creates the resources of the tests in its namespace",
			t.gvk,
		)

		return nil
	}

	t.nodesPath = strings.Split(t.spec.NodesPath, ".")

	return nil
}

// get returns the test named name, and why the controller cannot run it.
func (t *Tests) get(name string) (*test, string) {
	found, ok := t.tests[name]
	if !ok {
		return nil, fmt.Sprintf("no ValidationTest %s was in the test files when the controller-manager started", name)
	}

	return found, found.unsupported
}

// gvks returns the kinds of the templates of the tests that the controller can run, once each.
func (t *Tests) gvks() []schema.GroupVersionKind {
	var gvks []schema.GroupVersionKind

	for _, name := range t.names() {
		found := t.tests[name]
		if found.unsupported == "" && !slices.Contains(gvks, found.gvk) {
			gvks = append(gvks, found.gvk)
		}
	}

	return gvks
}

// RunnerKinds returns the kinds of the runner resources of the tests that the controller can run, once each.
func (t *Tests) RunnerKinds() []schema.GroupVersionKind {
	var runnerKinds []schema.GroupVersionKind

	for _, gvk := range t.gvks() {
		if cachedType(gvk) == nil {
			runnerKinds = append(runnerKinds, gvk)
		}
	}

	return runnerKinds
}

// names returns the names of the tests, in order.
func (t *Tests) names() []string {
	names := make([]string, 0, len(t.tests))
	for name := range t.tests {
		names = append(names, name)
	}

	slices.Sort(names)

	return names
}
