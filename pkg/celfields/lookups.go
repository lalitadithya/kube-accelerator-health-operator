package celfields

// NVSentinel: commons/pkg/celfields/lookups.go

import (
	"cel.dev/cel-go/cel"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// lookupArgs is the number of arguments of lookup(apiVersion, kind, namespace, name).
// NVSentinel: commons/pkg/celfields/lookups.go: lookupArgs
const lookupArgs = 4

// LookupTarget is a GVK that an expression reads through lookup(), with the
// field paths that it reads from the returned object.
// NVSentinel: commons/pkg/celfields/lookups.go: LookupTarget
type LookupTarget struct {
	APIVersion string
	Kind       string
	// Paths are as in [FieldPaths]: each path is a slice of segments, and
	// stands for the whole subtree under it. Paths is nil when Derivable is
	// false.
	Paths [][]string
	// Derivable is false when the expression uses a returned object as a whole,
	// as in size(lookup(...)), or when the walk stopped early. No set of paths
	// then describes the read, so the caller must read the GVK through the
	// API. A pruned cache entry answers without the fields that it dropped.
	Derivable bool
}

// LookupTargets returns the GVKs that compiled reads through calls of
// lookupFunc, one entry for each GVK. It takes only the calls that give their
// apiVersion and kind as string literals. The GVK of another call is not known
// before the expression runs, so the cache cannot hold it.
//
// objectVar is the variable of the watched object, which the calls can read to
// name their object. An empty lookupFunc means that the environment of the
// caller has no such function, and gives no target.
//
// No target is derivable when the walk stopped at a use of the whole watched
// object. A call after that point can read other fields of a GVK, and a cache
// pruned to the paths found so far drops them.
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

// lookupFieldPath is one field path that an expression reads from the object
// of a lookup() call, with the apiVersion and the kind of the call. An empty
// path means that the expression used the whole object.
// NVSentinel: commons/pkg/celfields/lookups.go: lookupFieldPath
type lookupFieldPath struct {
	apiVersion string
	kind       string
	path       []string
}

// mergeFieldPathsByGVK merges the field paths into one target for each GVK, in
// the order of the first use of each GVK. An empty path makes its GVK not
// derivable, and drops the paths of that GVK.
// NVSentinel: commons/pkg/celfields/lookups.go: mergeFieldPathsByGVK
func mergeFieldPathsByGVK(fieldPaths []lookupFieldPath) []LookupTarget {
	if len(fieldPaths) == 0 {
		return nil
	}

	// positionOfGVK gives the index of the target of each GVK in lookupTargets.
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
