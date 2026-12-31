package validationtests

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// Test is a ValidationTest as the validation controller runs it, with the fields of a test and of a test provider.
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TestConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ProviderConfig
type Test struct {
	// Name is the name of the ValidationTest.
	Name string
	// Spec is the spec of the ValidationTest.
	Spec incidentv1alpha1.ValidationTestSpec
	// Template is the test object of a run.
	Template *unstructured.Unstructured
	// GVK is the kind of the template.
	GVK schema.GroupVersionKind
	// Kind is what runs the template.
	Kind TemplateKind
	// NodesPath is spec.nodesPath, split at the dots.
	NodesPath []string
	// PassIf is the compiled passIf expression of a runner test, or nil for none.
	PassIf *celrule.PassIfRule
	// Unsupported says why the controller cannot run the test, and is empty for a test that it can run.
	Unsupported string
}

// readTemplate reads the template of the test, which the controller-manager decoded strictly, and finds its kind.
func (t *Test) readTemplate(mapper meta.RESTMapper) error {
	t.Template = &unstructured.Unstructured{}
	if err := t.Template.UnmarshalJSON(t.Spec.Template.Raw); err != nil {
		return fmt.Errorf("failed to decode the template: %w", err)
	}

	t.GVK = t.Template.GroupVersionKind()

	switch t.GVK {
	case JobGVK:
		t.Kind = KindJob
	case PodGVK:
		t.Unsupported = "the template is a Pod, which only a Preflight rule runs, as a check in the pods of a workload"
	default:
		t.Kind = KindRunner

		if err := t.readRunner(mapper); err != nil {
			return fmt.Errorf("failed to check the resource of the test runner: %w", err)
		}
	}

	return nil
}

// readRunner checks the kind of a runner test, unsupported when not served in a namespace, and splits nodesPath.
func (t *Test) readRunner(mapper meta.RESTMapper) error {
	mapping, err := mapper.RESTMapping(t.GVK.GroupKind(), t.GVK.Version)
	if err != nil {
		if meta.IsNoMatchError(err) {
			t.Unsupported = fmt.Sprintf("the API server does not serve %s", t.GVK)

			return nil
		}

		return fmt.Errorf("failed to find the resource of %s: %w", t.GVK, err)
	}

	if mapping.Scope.Name() != meta.RESTScopeNameNamespace {
		t.Unsupported = fmt.Sprintf(
			"%s is cluster-scoped, and the validation controller creates the resources of the tests in its namespace",
			t.GVK,
		)

		return nil
	}

	t.NodesPath = strings.Split(t.Spec.NodesPath, ".")

	return nil
}
