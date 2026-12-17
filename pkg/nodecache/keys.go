// Package nodecache decides which node fields a cache keeps. It ports the
// nodecache package of NVSentinel.
//
// A node has about a hundred labels. On a large cluster, the labels of the
// nodes are most of the memory of an informer. The rules name the few keys
// that they read, and the rules are configuration. So a component knows the
// keys before the cache gets the first node.
package nodecache

// NVSentinel: commons/pkg/nodecache/keys.go

import (
	"fmt"
	"maps"
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// The path segments that the cache can prune. The cache keeps spec whole for a
// Node rule, because spec is small, and never keeps status. The other metadata
// fields are small, and the cache keeps them whole, except managedFields.
// managedFields is large, so the cache keeps it only when a rule reads it.
// NVSentinel: commons/pkg/nodecache/keys.go: metadataSegment
const (
	metadataSegment      = "metadata"
	labelsSegment        = "labels"
	annotationsSegment   = "annotations"
	managedFieldsSegment = "managedFields"
	statusSegment        = "status"

	allRetained = "<all>"
)

// Keys is the set of label and annotation keys that a cached node keeps, and
// whether it keeps metadata.managedFields.
//
// The zero value keeps every label, every annotation, and managedFields, so a
// caller that built no set prunes nothing. A dropped key makes a rule read the
// node as if the key were absent. [NewPruningKeys] starts from nothing, and
// keeps only what the caller adds.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys
type Keys struct {
	labels             map[string]struct{}
	annotations        map[string]struct{}
	pruneLabels        bool
	pruneAnnotations   bool
	pruneManagedFields bool
	hasNodeRule        bool
	effects            []RuleEffect
}

// RuleEffect is what one Node expression asks the cache to keep.
//
// KeepAllLabels is true when the expression reads labels without a fixed key,
// for example with a prefix check or a key that it computes. The cache then
// keeps every label. ReadsStatus is true when the expression reads the node
// status. The cache still drops the status, so the rule sees an empty status.
// NVSentinel: commons/pkg/nodecache/keys.go: RuleEffect
type RuleEffect struct {
	Expression         string
	ParseError         error
	Incomplete         bool
	KeepAllLabels      bool
	KeepAllAnnotations bool
	ReadsStatus        bool
}

// NewPruningKeys returns a set that keeps no labels, no annotations, and no
// managedFields until the caller adds them. A component uses this set when it
// builds the cache from its own keys and from Node rules.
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

// AddLabel keeps one label key. It ignores an empty key. A set that does not
// prune labels already keeps every label, so AddLabel records nothing.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddLabel
func (k *Keys) AddLabel(key string) {
	if key == "" || !k.pruneLabels {
		return
	}

	k.labels[key] = struct{}{}
}

// AddAnnotation keeps one annotation key. It ignores an empty key. A set that
// does not prune annotations already keeps every annotation, so AddAnnotation
// records nothing.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddAnnotation
func (k *Keys) AddAnnotation(key string) {
	if key == "" || !k.pruneAnnotations {
		return
	}

	k.annotations[key] = struct{}{}
}

// AddNodeExpression records the node fields that expression reads.
//
// An expression that does not parse, or that uses the node as a whole, keeps
// all of metadata. A rule reads a lost key as absent. Each expression counts as
// a Node rule, also one that does not parse, so the caller keeps the node spec
// and metadata.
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

// PruneManagedFields reports whether the cache drops metadata.managedFields,
// because no rule reads it.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.PruneManagedFields
func (k Keys) PruneManagedFields() bool {
	return k.pruneManagedFields
}

// HasNodeRule reports whether the caller added a Node expression. A component
// that keeps spec only for Node rules uses it.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.HasNodeRule
func (k Keys) HasNodeRule() bool {
	return k.hasNodeRule
}

// Effects returns what each added Node expression asked the cache to keep.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.Effects
func (k Keys) Effects() []RuleEffect {
	return slices.Clone(k.effects)
}

// RetainLabels returns the entries of in that this set keeps, and the entries
// that extra names. A set that does not prune labels returns in, not a copy.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainLabels
func (k Keys) RetainLabels(in map[string]string, extra []string) map[string]string {
	if !k.pruneLabels {
		return in
	}

	return retain(in, k.labels, extra)
}

// RetainAnnotations returns the entries of in that this set keeps, and the
// entries that extra names. A set that does not prune annotations returns in,
// not a copy.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainAnnotations
func (k Keys) RetainAnnotations(in map[string]string, extra []string) map[string]string {
	if !k.pruneAnnotations {
		return in
	}

	return retain(in, k.annotations, extra)
}

// RetainedLabelNames returns the label keys that this set keeps, for a startup
// log. It returns "<all>" when the set keeps every label.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainedLabelNames
func (k Keys) RetainedLabelNames() string {
	return retainedNames(k.labels, k.pruneLabels)
}

// RetainedAnnotationNames returns the annotation keys that this set keeps, for a
// startup log. It returns "<all>" when the set keeps every annotation.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainedAnnotationNames
func (k Keys) RetainedAnnotationNames() string {
	return retainedNames(k.annotations, k.pruneAnnotations)
}

// retain returns the entries of in that keys or extra name. A nil map stays
// nil, so a caller that checks for an absent map still sees none. retain walks
// the keys, not the map, because there are far fewer keys than entries.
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

// addPath records one field path. The cache prunes only the label and
// annotation maps, so this set needs no name for a path into spec.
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

// addMetadataPath records a path that starts at metadata. The whole of
// metadata keeps both maps and managedFields. A path that stops at a map keeps
// every entry of that map, and a longer path names one key. Other metadata
// fields, such as generation, need no key: a Node rule keeps them.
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

// addMapKey records a path that reaches one map. A path that stops at the map
// reads every entry, so the set no longer prunes the map. A longer path names a
// key.
// NVSentinel: commons/pkg/nodecache/keys.go: addMapKey
func addMapKey(path []string, keepAll, prune *bool, addKey func(string)) {
	if len(path) == 2 {
		*keepAll = true
		*prune = false

		return
	}

	addKey(path[2])
}

// NVSentinel: commons/pkg/nodecache/keys.go: Keys.keepWholeMetadata
func (k *Keys) keepWholeMetadata(effect *RuleEffect) {
	effect.KeepAllLabels = true
	effect.KeepAllAnnotations = true

	k.pruneLabels = false
	k.pruneAnnotations = false
	k.pruneManagedFields = false
}

// NVSentinel: commons/pkg/nodecache/keys.go: retainedNames
func retainedNames(keys map[string]struct{}, prune bool) string {
	if !prune {
		return allRetained
	}

	return fmt.Sprint(slices.Sorted(maps.Keys(keys)))
}
