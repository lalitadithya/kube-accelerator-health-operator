package validation

import (
	"context"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// templateKind is what runs the template of a ValidationTest.
type templateKind int

const (
	// kindRunner is the custom resource of a Kubernetes-native test runner, such as the Certification of NVCRE.
	kindRunner templateKind = iota
	// kindJob is a batch/v1 Job, which the controller runs.
	kindJob
	// kindPod is a v1 Pod, which the controller runs.
	kindPod
)

var (
	// jobGVK is the kind of a Job template.
	jobGVK = batchv1.SchemeGroupVersion.WithKind("Job")
	// podGVK is the kind of a Pod template.
	podGVK = corev1.SchemeGroupVersion.WithKind("Pod")
)

// test is a ValidationTest as the controller runs it, with the fields of a test and of a test provider.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TestConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ProviderConfig
type test struct {
	// name is the name of the ValidationTest.
	name string
	// spec is the spec of the ValidationTest.
	spec v1alpha1.ValidationTestSpec
	// template is the test resource of a run.
	template *unstructured.Unstructured
	// gvk is the kind of the template.
	gvk schema.GroupVersionKind
	// kind is what runs the template.
	kind templateKind
	// nodesPath is spec.nodesPath, split at the dots.
	nodesPath []string
	// passIf is the compiled passIf expression, or nil for none.
	passIf *celrule.ResultRule
	// unsupported says why the controller cannot run the test, and is empty for a test that it can run.
	unsupported string
}

// timeout returns the longest time of one attempt, or 0 when the test has no limit.
func (t *test) timeout() time.Duration {
	if t.spec.Timeout == nil {
		return 0
	}

	return t.spec.Timeout.Duration
}

// Tests holds the ValidationTests that the controller read when it started.
// NVSentinel: lifecycle-manager/pkg/config/config.go: Config
type Tests struct {
	// tests are the tests by name.
	tests map[string]*test
}

// LoadTests reads the ValidationTests with reader, and fails for a template or a passIf expression that is not correct.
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
		logger.Info("Read the ValidationTests", "tests", len(tests.tests))
	}

	return tests, nil
}

// newTest prepares validationTest: it compiles its passIf expression and reads its template.
func newTest(validationTest *v1alpha1.ValidationTest, mapper meta.RESTMapper) (*test, error) {
	t := &test{name: validationTest.Name, spec: validationTest.Spec}

	if t.spec.PassIf != "" {
		passIf, err := celrule.NewResultRule(t.spec.PassIf)
		if err != nil {
			return nil, fmt.Errorf("failed to compile passIf: %w", err)
		}

		t.passIf = passIf
	}

	if t.spec.Plugin != "" {
		t.unsupported = fmt.Sprintf("the test needs the plugin %s, and the lifecycle controller calls no plugin yet",
			t.spec.Plugin)

		return t, nil
	}

	if err := t.readTemplate(mapper); err != nil {
		return nil, fmt.Errorf("failed to read the template: %w", err)
	}

	return t, nil
}

// readTemplate reads the template of the test, and finds its kind: a Job, a Pod, or a test runner resource.
func (t *test) readTemplate(mapper meta.RESTMapper) error {
	t.template = &unstructured.Unstructured{}
	if err := t.template.UnmarshalJSON(t.spec.Template.Raw); err != nil {
		return fmt.Errorf("failed to decode the template: %w", err)
	}

	t.gvk = t.template.GroupVersionKind()

	switch t.gvk {
	case jobGVK:
		t.kind = kindJob

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(t.template.Object, &batchv1.Job{}); err != nil {
			return fmt.Errorf("failed to decode the Job: %w", err)
		}
	case podGVK:
		t.kind = kindPod

		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(t.template.Object, &corev1.Pod{}); err != nil {
			return fmt.Errorf("failed to decode the Pod: %w", err)
		}
	default:
		t.kind = kindRunner

		if err := t.readRunner(mapper); err != nil {
			return fmt.Errorf("failed to check the resource of the test runner: %w", err)
		}
	}

	return nil
}

// readRunner checks the kind and the nodesPath of a runner test: a kind not served in a namespace is unsupported.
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
		return fmt.Errorf("failed to set the nodesPath %s: %w", t.spec.NodesPath, err)
	}

	return nil
}

// get returns the test named name, and why the controller cannot run it.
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
