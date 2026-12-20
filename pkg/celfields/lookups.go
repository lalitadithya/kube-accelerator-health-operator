package celfields

// NVSentinel: commons/pkg/celfields/lookups.go

import (
	"cel.dev/cel-go/cel"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// lookupArgs is the number of arguments of lookup(apiVersion, kind, namespace, name).
// NVSentinel: commons/pkg/celfields/lookups.go: lookupArgs
const lookupArgs = 4

// LookupTarget is a GVK that an expression reads through lookup(), with the field paths that it reads of the objects.
// NVSentinel: commons/pkg/celfields/lookups.go: LookupTarget
type LookupTarget struct {
	// APIVersion is the apiVersion of the GVK.
	APIVersion string
	// Kind is the kind of the GVK.
	Kind string
	// Paths are the field paths that the expression reads, as in [FieldPaths], or nil when Derivable is false.
	Paths [][]string
	// Derivable is false when no set of paths describes the read, and the caller must read the GVK through the API.
	Derivable bool
}

// LookupTargets returns one target for each GVK that compiled reads through calls of lookupFunc with literal GVKs.
// NVSentinel: commons/pkg/celfields/lookups.go: LookupTargets
func LookupTargets(compiled *cel.Ast, objectVar, lookupFunc string) []LookupTarget {
	if compiled == nil || compiled.NativeRep() == nil {
		return nil
	}

	w := walkExpression(compiled, objectVar, lookupFunc)
	targets := mergeFieldPathsByGVK(w.lookupFieldPaths)

	if !w.ok {
		for i := range targets {
			targets[i].Derivable = false
			targets[i].Paths = nil
		}
	}

	return targets
}

// lookupFieldPath is one field path that an expression reads from the object of a lookup() call.
// NVSentinel: commons/pkg/celfields/lookups.go: lookupFieldPath
type lookupFieldPath struct {
	// apiVersion is the apiVersion of the call.
	apiVersion string
	// kind is the kind of the call.
	kind string
	// path is the field path, or empty for a use of the whole object.
	path []string
}

// mergeFieldPathsByGVK merges the field paths into one target for each GVK, in the order of the first use of each GVK.
// NVSentinel: commons/pkg/celfields/lookups.go: mergeFieldPathsByGVK
func mergeFieldPathsByGVK(fieldPaths []lookupFieldPath) []LookupTarget {
	if len(fieldPaths) == 0 {
		return nil
	}

	lookupTargets := make([]LookupTarget, 0, len(fieldPaths))
	positionOfGVK := make(map[schema.GroupVersionKind]int, len(fieldPaths))

	for _, fieldPath := range fieldPaths {
		gvk := schema.FromAPIVersionAndKind(fieldPath.apiVersion, fieldPath.kind)

		position, seen := positionOfGVK[gvk]
		if !seen {
			position = len(lookupTargets)
			positionOfGVK[gvk] = position

			lookupTargets = append(lookupTargets, LookupTarget{
				APIVersion: fieldPath.apiVersion,
				Kind:       fieldPath.kind,
				Derivable:  true,
			})
		}

		target := &lookupTargets[position]

		if len(fieldPath.path) == 0 {
			target.Derivable = false

			continue
		}

		target.Paths = append(target.Paths, fieldPath.path)
	}

	for i := range lookupTargets {
		target := &lookupTargets[i]

		if target.Derivable {
			target.Paths = sortedUniquePaths(target.Paths)
		} else {
			target.Paths = nil
		}
	}

	return lookupTargets
}
