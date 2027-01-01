package celrule

import (
	"fmt"
	"strings"

	"github.com/google/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// NodeFields are the fields of a Node that Node rules read, for a watch that wakes only on a change of these fields.
type NodeFields struct {
	// paths are the paths of the fields.
	paths [][]string
	// all is true when a rule reads the whole Node, or when the paths of a rule are not known.
	all bool
}

// ReadNodeFields returns the fields of a Node that the expressions with the options read.
func ReadNodeFields(expressions []string, options ...cel.EnvOption) NodeFields {
	var fields NodeFields

	for _, expression := range expressions {
		paths, isComplete, err := NodeFieldPaths(expression, options...)
		if err != nil || !isComplete {
			fields.all = true

			continue
		}

		fields.paths = append(fields.paths, paths...)
	}

	return fields
}

// AddLabel adds the label with the key to the fields.
func (f *NodeFields) AddLabel(key string) {
	f.paths = append(f.paths, []string{"metadata", "labels", key})
}

// Changed reports whether a field differs between oldNode and newNode, also when the change cannot be known.
func (f NodeFields) Changed(oldNode, newNode *corev1.Node) bool {
	if f.all {
		oldCopy, newCopy := oldNode.DeepCopy(), newNode.DeepCopy()
		oldCopy.ResourceVersion, newCopy.ResourceVersion = "", ""

		return !apiequality.Semantic.DeepEqual(oldCopy, newCopy)
	}

	if len(f.paths) == 0 {
		return false
	}

	oldContent, oldErr := runtime.DefaultUnstructuredConverter.ToUnstructured(oldNode)
	newContent, newErr := runtime.DefaultUnstructuredConverter.ToUnstructured(newNode)

	if oldErr != nil || newErr != nil {
		return true
	}

	for _, path := range f.paths {
		oldValue, oldFound, _ := unstructured.NestedFieldNoCopy(oldContent, path...)
		newValue, newFound, _ := unstructured.NestedFieldNoCopy(newContent, path...)

		if oldFound != newFound || !apiequality.Semantic.DeepEqual(oldValue, newValue) {
			return true
		}
	}

	return false
}

// UncachedField returns the Node field outside each cache that a NewNode rule or a readiness criterion reads, or "".
func UncachedField(expression string) (string, error) {
	paths, _, err := NodeFieldPaths(expression, CriteriaOptions()...)
	if err != nil {
		return "", fmt.Errorf("failed to find the fields that the expression reads: %w", err)
	}

	for _, path := range paths {
		if readsManagedFields(path) {
			return managedFieldsField, nil
		}
	}

	return "", nil
}

// UncachedPipelineField returns the field outside the cache that a Node rule of a PipelinePolicy reads, or "".
func UncachedPipelineField(expression string) (string, error) {
	paths, isComplete, err := NodeFieldPaths(expression)
	if err != nil {
		return "", fmt.Errorf("failed to find the fields that the expression reads: %w", err)
	}

	if !isComplete {
		return NodeVar, nil
	}

	for _, path := range paths {
		if readsManagedFields(path) {
			return managedFieldsField, nil
		}

		readsStatus := path[0] == sharedtypes.StatusSegment &&
			(len(path) == 1 || path[1] != sharedtypes.ConditionsSegment)
		if readsStatus {
			return NodeVar + "." + strings.Join(path[:min(len(path), 2)], "."), nil
		}
	}

	return "", nil
}

// readsManagedFields reports whether path is under the managed fields of the metadata of a Node, which no cache keeps.
func readsManagedFields(path []string) bool {
	return len(path) > 1 && path[0] == sharedtypes.MetadataSegment && path[1] == managedFieldsSegment
}
