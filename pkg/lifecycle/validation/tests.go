package validation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// templateKind is what runs the template of a ValidationTest.
type templateKind int

const (
	// kindRunner is the custom resource of a Kubernetes-native test runner, such as the Certification of NVCRE. The
	// controller of the runner runs the test.
	kindRunner templateKind = iota
	// kindJob is a batch/v1 Job, which the controller runs.
	kindJob
	// kindPod is a v1 Pod, which the controller runs.
	kindPod
)

var (
	jobGVK = batchv1.SchemeGroupVersion.WithKind("Job")
	podGVK = corev1.SchemeGroupVersion.WithKind("Pod")
)

// test is a ValidationTest, as the controller runs it. A ValidationTest has the fields of both a test and its test
// provider of the lifecycle-manager.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TestConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ProviderConfig
type test struct {
	name string
	spec v1alpha1.ValidationTestSpec
	// template is the test resource of a run, and gvk is its kind.
	template *unstructured.Unstructured
	gvk      schema.GroupVersionKind
	kind     templateKind
	// nodesPath is spec.nodesPath, split at the dots.
	nodesPath []string
	passIf    *celrule.ResultRule
	// unsupported says why the controller cannot run the test. It is empty for a test that the controller can run.
	unsupported string
}

// timeout returns the longest time of one attempt, or 0 when the test has no limit.
func (t *test) timeout() time.Duration {
	if t.spec.Timeout == nil {
		return 0
	}

	return t.spec.Timeout.Duration
}

// Tests holds the ValidationTests. The controller reads them once, when it starts, as the lifecycle-manager of
// NVSentinel reads its ValidationConfiguration. A change of a test takes effect at the next start.
// NVSentinel: lifecycle-manager/pkg/config/config.go: Config
type Tests struct {
	tests map[string]*test
}

// LoadTests reads the ValidationTests from the API server with reader, and prepares their templates and passIf
// expressions. It fails for a template or an expression that is not correct, so the controller does not start with a
// test that it cannot read. A test that needs a plugin, or whose kind the API server does not serve, stays known with
// the reason. A request that names such a test fails it.
// NVSentinel: lifecycle-manager/pkg/config/config.go: LoadConfig
func LoadTests(ctx context.Context, reader client.Reader, mapper meta.RESTMapper) (*Tests, error) {
	logger := klog.FromContext(ctx)

	list := &v1alpha1.ValidationTestList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the ValidationTests: %w", err)
	}

	tests := &Tests{tests: map[string]*test{}}

	for i := range list.Items {
		t, err := newTest(&list.Items[i], mapper)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize ValidationTest %s: %w", list.Items[i].Name, err)
		}

		if t.unsupported != "" {
			logger.Info("The lifecycle controller cannot run a ValidationTest; a request that names it fails it",
				"test", t.name, "reason", t.unsupported)
		}

		tests.tests[t.name] = t
	}

	if len(tests.tests) == 0 {
		logger.Info("No ValidationTest: the lifecycle controller fails every test of a ValidationRequest")
	} else {
		logger.Info("Read the ValidationTests", "tests", tests.names())
	}

	return tests, nil
}

// newTest prepares validationTest. The API server validated its fields, so newTest checks only what the API server
// cannot. The passIf expression must compile, and the template must be a correct Job or Pod, or a served kind.
func newTest(validationTest *v1alpha1.ValidationTest, mapper meta.RESTMapper) (*test, error) {
	t := &test{name: validationTest.Name, spec: validationTest.Spec}

	if t.spec.PassIf != "" {
		passIf, err := celrule.NewResultRule(t.spec.PassIf)
		if err != nil {
			return nil, fmt.Errorf("passIf: %w", err)
		}

		t.passIf = passIf
	}

	if t.spec.Plugin != "" {
		t.unsupported = fmt.Sprintf("the test needs the plugin %s, and the lifecycle controller calls no plugin yet",
			t.spec.Plugin)

		return t, nil
	}

	if t.spec.Template == nil {
		return nil, errors.New("the test has no template and no plugin")
	}

	if err := t.readTemplate(mapper); err != nil {
		return nil, err
	}

	return t, nil
}

// readTemplate reads the template of the test, and finds its kind: a Job, a Pod, or the custom resource of a test
// runner.
func (t *test) readTemplate(mapper meta.RESTMapper) error {
	t.template = &unstructured.Unstructured{}
	if err := t.template.UnmarshalJSON(t.spec.Template.Raw); err != nil {
		return fmt.Errorf("template: %w", err)
	}

	t.gvk = t.template.GroupVersionKind()

	switch t.gvk {
	case jobGVK:
		t.kind = kindJob

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(t.template.Object, &batchv1.Job{}); err != nil {
			return fmt.Errorf("template: %w", err)
		}
	case podGVK:
		t.kind = kindPod

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(t.template.Object, &corev1.Pod{}); err != nil {
			return fmt.Errorf("template: %w", err)
		}
	default:
		t.kind = kindRunner

		return t.readRunner(mapper)
	}

	return nil
}

// readRunner checks the kind of the custom resource of a test runner, and its nodesPath. A kind that the API server
// does not serve, or a cluster-scoped kind, makes the test unsupported.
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
		t.unsupported = fmt.Sprintf("%s is cluster-scoped, and the lifecycle controller creates the resources of "+
			"the tests in its namespace", t.gvk)

		return nil
	}

	t.nodesPath = strings.Split(t.spec.NodesPath, ".")

	if err := unstructured.SetNestedStringSlice(t.template.DeepCopy().Object, nil, t.nodesPath...); err != nil {
		return fmt.Errorf("nodesPath %s: %w", t.spec.NodesPath, err)
	}

	return nil
}

// get returns the test named name, and why the controller cannot run it. It returns nil and a reason when no
// ValidationTest had the name when the controller started.
func (t *Tests) get(name string) (*test, string) {
	found, ok := t.tests[name]
	if !ok {
		return nil, fmt.Sprintf("no ValidationTest %s existed when the lifecycle controller started", name)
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

// names returns the names of the tests, in order.
func (t *Tests) names() []string {
	names := make([]string, 0, len(t.tests))
	for name := range t.tests {
		names = append(names, name)
	}

	slices.Sort(names)

	return names
}
