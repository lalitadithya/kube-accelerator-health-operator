package nodecache

// NVSentinel: commons/pkg/nodecache/keys.go

import (
	"fmt"
	"maps"
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// The path segments of the Node fields that the cache can prune.
// NVSentinel: commons/pkg/nodecache/keys.go: metadataSegment
const (
	// metadataSegment is the path segment of the metadata of a Node.
	metadataSegment = "metadata"
	// labelsSegment is the path segment of the labels in the metadata.
	labelsSegment = "labels"
	// annotationsSegment is the path segment of the annotations in the metadata.
	annotationsSegment = "annotations"
	// managedFieldsSegment is the path segment of the managed fields in the metadata.
	managedFieldsSegment = "managedFields"
	// statusSegment is the path segment of the status of a Node.
	statusSegment = "status"

	// allRetained is the list of the keys of a set that keeps every key.
	allRetained = "<all>"
)

// Keys is the set of label and annotation keys that a cached node keeps, and whether it keeps metadata.managedFields.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys
type Keys struct {
	// labels are the label keys that the set keeps.
	labels map[string]struct{}
	// annotations are the annotation keys that the set keeps.
	annotations map[string]struct{}
	// pruneLabels drops the labels that labels does not name.
	pruneLabels bool
	// pruneAnnotations drops the annotations that annotations does not name.
	pruneAnnotations bool
	// pruneManagedFields drops metadata.managedFields.
	pruneManagedFields bool
	// hasNodeRule tells that the caller added a Node expression.
	hasNodeRule bool
	// effects are the effects of the added Node expressions, in order.
	effects []RuleEffect
}

// RuleEffect is what one Node expression asks the cache to keep.
// NVSentinel: commons/pkg/nodecache/keys.go: RuleEffect
type RuleEffect struct {
	// Expression is the CEL expression of the rule.
	Expression string
	// ParseError is the error of an expression that does not parse.
	ParseError error
	// Incomplete tells that the expression reads the Node in a way that names no complete list of fields.
	Incomplete bool
	// KeepAllLabels tells that the expression reads the labels with no fixed key, so the cache keeps every label.
	KeepAllLabels bool
	// KeepAllAnnotations tells that the expression reads the annotations with no fixed key.
	KeepAllAnnotations bool
	// ReadsStatus tells that the expression reads the status, which the cache drops.
	ReadsStatus bool
}

// NewPruningKeys returns a set that keeps no labels, no annotations and no managedFields until the caller adds them.
// NVSentinel: commons/pkg/nodecache/keys.go: NewPruningKeys
func NewPruningKeys() Keys {
	return Keys{
		labels:             make(map[string]struct{}),
		annotations:        make(map[string]struct{}),
		pruneLabels:        true,
		pruneAnnotations:   true,
		pruneManagedFields: true,
	}
}

// AddLabel keeps one label key, and ignores an empty key.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddLabel
func (k *Keys) AddLabel(key string) {
	if key == "" || !k.pruneLabels {
		return
	}

	k.labels[key] = struct{}{}
}

// AddAnnotation keeps one annotation key, and ignores an empty key.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddAnnotation
func (k *Keys) AddAnnotation(key string) {
	if key == "" || !k.pruneAnnotations {
		return
	}

	k.annotations[key] = struct{}{}
}

// AddNodeExpression records the node fields that expression reads, also for an expression that does not parse.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddNodeExpression
func (k *Keys) AddNodeExpression(expression string) RuleEffect {
	k.hasNodeRule = true

	effect := RuleEffect{Expression: expression}

	paths, isComplete, err := celrule.NodeFieldPaths(expression)
	if err != nil {
		effect.ParseError = err
		k.keepWholeMetadata(&effect)
		k.effects = append(k.effects, effect)

		return effect
	}

	if !isComplete {
		effect.Incomplete = true
		effect.ReadsStatus = true
		k.keepWholeMetadata(&effect)
		k.effects = append(k.effects, effect)

		return effect
	}

	for _, path := range paths {
		k.addPath(path, &effect)
	}

	k.effects = append(k.effects, effect)

	return effect
}

// PruneLabels reports whether the cache drops the labels that the set does not name.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.PruneLabels
func (k Keys) PruneLabels() bool {
	return k.pruneLabels
}

// PruneAnnotations reports whether the cache drops the annotations that the set does not name.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.PruneAnnotations
func (k Keys) PruneAnnotations() bool {
	return k.pruneAnnotations
}

// PruneManagedFields reports whether the cache drops metadata.managedFields, because no rule reads them.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.PruneManagedFields
func (k Keys) PruneManagedFields() bool {
	return k.pruneManagedFields
}

// HasNodeRule reports whether the caller added a Node expression.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.HasNodeRule
func (k Keys) HasNodeRule() bool {
	return k.hasNodeRule
}

// Effects returns what each added Node expression asked the cache to keep.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.Effects
func (k Keys) Effects() []RuleEffect {
	return slices.Clone(k.effects)
}

// RetainLabels returns the entries of in that the set keeps or extra names, or in itself when the set keeps all.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainLabels
func (k Keys) RetainLabels(in map[string]string, extra []string) map[string]string {
	if !k.pruneLabels {
		return in
	}

	return retain(in, k.labels, extra)
}

// RetainAnnotations returns the entries of in that the set keeps or extra names, or in itself when the set keeps all.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainAnnotations
func (k Keys) RetainAnnotations(in map[string]string, extra []string) map[string]string {
	if !k.pruneAnnotations {
		return in
	}

	return retain(in, k.annotations, extra)
}

// RetainedLabelNames returns the label keys that the set keeps for a startup log, or "<all>" for every label.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainedLabelNames
func (k Keys) RetainedLabelNames() string {
	return retainedNames(k.labels, k.pruneLabels)
}

// RetainedAnnotationNames returns the annotation keys that the set keeps for a startup log, or "<all>" for all.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainedAnnotationNames
func (k Keys) RetainedAnnotationNames() string {
	return retainedNames(k.annotations, k.pruneAnnotations)
}

// retain returns the entries of in that keys or extra name, and nil for a nil in.
// NVSentinel: commons/pkg/nodecache/keys.go: retain
func retain(in map[string]string, keys map[string]struct{}, extra []string) map[string]string {
	if in == nil {
		return nil
	}

	out := make(map[string]string, len(keys)+len(extra))

	for key := range keys {
		if value, present := in[key]; present {
			out[key] = value
		}
	}

	for _, key := range extra {
		if value, present := in[key]; present {
			out[key] = value
		}
	}

	return out
}

// addPath records one field path of an expression.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.addPath
func (k *Keys) addPath(path []string, effect *RuleEffect) {
	if len(path) == 0 {
		effect.ReadsStatus = true
		k.keepWholeMetadata(effect)

		return
	}

	switch path[0] {
	case statusSegment:
		effect.ReadsStatus = true
	case metadataSegment:
		k.addMetadataPath(path, effect)
	}
}

// addMetadataPath records a path that starts at metadata.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.addMetadataPath
func (k *Keys) addMetadataPath(path []string, effect *RuleEffect) {
	if len(path) == 1 {
		k.keepWholeMetadata(effect)

		return
	}

	switch path[1] {
	case labelsSegment:
		addMapKey(path, &effect.KeepAllLabels, &k.pruneLabels, k.AddLabel)
	case annotationsSegment:
		addMapKey(path, &effect.KeepAllAnnotations, &k.pruneAnnotations, k.AddAnnotation)
	case managedFieldsSegment:
		k.pruneManagedFields = false
	}
}

// addMapKey records a path into one map: the whole map, or one key of it.
// NVSentinel: commons/pkg/nodecache/keys.go: addMapKey
func addMapKey(path []string, keepAll, prune *bool, addKey func(string)) {
	if len(path) == 2 {
		*keepAll = true
		*prune = false

		return
	}

	addKey(path[2])
}

// keepWholeMetadata keeps every label, every annotation and the managed fields.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.keepWholeMetadata
func (k *Keys) keepWholeMetadata(effect *RuleEffect) {
	effect.KeepAllLabels = true
	effect.KeepAllAnnotations = true

	k.pruneLabels = false
	k.pruneAnnotations = false
	k.pruneManagedFields = false
}

// retainedNames returns the sorted keys, or allRetained when the set does not prune.
// NVSentinel: commons/pkg/nodecache/keys.go: retainedNames
func retainedNames(keys map[string]struct{}, prune bool) string {
	if !prune {
		return allRetained
	}

	return fmt.Sprint(slices.Sorted(maps.Keys(keys)))
}
