package celrule

import (
	"github.com/google/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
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
