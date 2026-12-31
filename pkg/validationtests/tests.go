package validationtests

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// Tests holds the ValidationTests that the controller-manager read when it started, as the controller runs them.
// NVSentinel: lifecycle-manager/pkg/config/config.go: Config
type Tests struct {
	// tests are the tests by name.
	tests map[string]*Test
}

// NewTests prepares the tests of validationTests, and fails for a template or a passIf expression that is not correct.
// NVSentinel: lifecycle-manager/pkg/config/config.go: loadTemplates
func NewTests(
	ctx context.Context,
	validationTests map[string]*incidentv1alpha1.ValidationTest,
	mapper meta.RESTMapper,
) (*Tests, error) {
	tests := &Tests{tests: map[string]*Test{}}

	for _, name := range slices.Sorted(maps.Keys(validationTests)) {
		validationTest, err := newTest(validationTests[name], mapper)
		if err != nil {
			return nil, fmt.Errorf("failed to initialize ValidationTest %s: %w", name, err)
		}

		if validationTest.Unsupported != "" {
			logger := klog.FromContext(ctx)
			logger.Info("The validation controller cannot run a ValidationTest; a request that names it fails it",
				"test", validationTest.Name,
				"reason", validationTest.Unsupported)
		}

		tests.tests[name] = validationTest
	}

	return tests, nil
}

// newTest prepares validationTest: it compiles its passIf expression and reads its template.
func newTest(validationTest *incidentv1alpha1.ValidationTest, mapper meta.RESTMapper) (*Test, error) {
	loaded := &Test{Name: validationTest.Name, Spec: validationTest.Spec}

	if loaded.Spec.PassIf != "" {
		passIf, err := celrule.NewPassIfRule(loaded.Spec.PassIf)
		if err != nil {
			return nil, fmt.Errorf("failed to compile passIf: %w", err)
		}

		loaded.PassIf = passIf
	}

	if loaded.Spec.Plugin != "" {
		loaded.Unsupported = fmt.Sprintf(
			"the test needs the plugin %s, and the validation controller calls no plugin yet",
			loaded.Spec.Plugin,
		)

		return loaded, nil
	}

	if err := loaded.readTemplate(mapper); err != nil {
		return nil, fmt.Errorf("failed to read the template: %w", err)
	}

	batchOfJob := loaded.Kind == KindJob && loaded.Spec.SupportsBatchingNodes
	if batchOfJob {
		loaded.Unsupported = "a Job runs on one node, so the test cannot run on a batch of nodes"
	}

	return loaded, nil
}

// Get returns the test named name, and why the controller cannot run it.
func (t *Tests) Get(name string) (*Test, string) {
	found, ok := t.tests[name]
	if !ok {
		return nil, fmt.Sprintf("no ValidationTest %s was in the test files when the controller-manager started", name)
	}

	return found, found.Unsupported
}

// GVKs returns the kinds of the templates of the tests that the controller can run, once each.
func (t *Tests) GVKs() []schema.GroupVersionKind {
	var gvks []schema.GroupVersionKind

	for _, name := range t.names() {
		found := t.tests[name]
		if found.Unsupported == "" && !slices.Contains(gvks, found.GVK) {
			gvks = append(gvks, found.GVK)
		}
	}

	return gvks
}

// RunnerKinds returns the kinds of the runner resources of the tests that the controller can run, once each.
func (t *Tests) RunnerKinds() []schema.GroupVersionKind {
	var runnerKinds []schema.GroupVersionKind

	for _, gvk := range t.GVKs() {
		if gvk != JobGVK {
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
