package nodecache

// NVSentinel: commons/pkg/nodecache/keys.go

import (
	"fmt"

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
	// statusSegment is the path segment of the status of a Node.
	statusSegment = "status"
	// managedFieldsSegment is the path segment of the managed fields in the metadata, which no cache keeps.
	managedFieldsSegment = "managedFields"
)

// managedFieldsField is the Node field of the managed fields, as a rule names it.
const managedFieldsField = "node.metadata.managedFields"

// Keys is the set of label and annotation keys that a cached node keeps.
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
	// hasNodeRule tells that the caller added a Node expression.
	hasNodeRule bool
	// statusFields are the fields of the status that a NewNode rule reads, by their JSON names.
	statusFields map[string]struct{}
	// wholeStatus keeps each field of the status, for a NewNode rule that reads the whole status or the whole Node.
	wholeStatus bool
}

// NewPruningKeys returns a set that keeps no labels and no annotations until the caller adds them.
// NVSentinel: commons/pkg/nodecache/keys.go: NewPruningKeys
func NewPruningKeys() Keys {
	return Keys{
		labels:           make(map[string]struct{}),
		annotations:      make(map[string]struct{}),
		pruneLabels:      true,
		pruneAnnotations: true,
		statusFields:     make(map[string]struct{}),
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

// AddNodeExpression records the node fields that expression reads, or all of metadata when no list of paths names them.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.AddNodeExpression
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.addPath
func (k *Keys) AddNodeExpression(expression string) {
	k.hasNodeRule = true

	paths, isComplete, err := celrule.NodeFieldPaths(expression)
	if err != nil || !isComplete {
		k.keepWholeMetadata()

		return
	}

	for _, path := range paths {
		if path[0] == metadataSegment {
			k.addMetadataPath(path)
		}
	}
}

// AddNewNodeExpression records the metadata and the status fields that the Node rule of a NewNode rule reads.
func (k *Keys) AddNewNodeExpression(expression string) {
	k.hasNodeRule = true

	paths, isComplete, err := celrule.NodeFieldPaths(expression, celrule.CriteriaOptions()...)
	if err != nil || !isComplete {
		k.keepWholeMetadata()
		k.wholeStatus = true

		return
	}

	for _, path := range paths {
		switch path[0] {
		case metadataSegment:
			k.addMetadataPath(path)
		case statusSegment:
			k.addStatusPath(path)
		}
	}
}

// UncachedField returns the Node field outside each cache that a NewNode rule or a readiness criterion reads, or "".
func UncachedField(expression string) (string, error) {
	paths, _, err := celrule.NodeFieldPaths(expression, celrule.CriteriaOptions()...)
	if err != nil {
		return "", fmt.Errorf("failed to find the fields that the expression reads: %w", err)
	}

	for _, path := range paths {
		readsManagedFields := len(path) > 1 && path[0] == metadataSegment && path[1] == managedFieldsSegment
		if readsManagedFields {
			return managedFieldsField, nil
		}
	}

	return "", nil
}

// ReadsStatus reports whether a NewNode rule reads a field of the status.
func (k Keys) ReadsStatus() bool {
	return k.wholeStatus || len(k.statusFields) > 0
}

// KeepsStatus reports whether the set keeps the field of the status with the JSON name field.
func (k Keys) KeepsStatus(field string) bool {
	_, kept := k.statusFields[field]

	return k.wholeStatus || kept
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

// HasNodeRule reports whether the caller added a Node expression.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.HasNodeRule
func (k Keys) HasNodeRule() bool {
	return k.hasNodeRule
}

// KeepsLabel reports whether the set keeps the label key: it keeps all the labels, or it names the key.
func (k Keys) KeepsLabel(key string) bool {
	if !k.pruneLabels {
		return true
	}

	_, kept := k.labels[key]

	return kept
}

// RetainLabels returns the labels that the set keeps, or labels itself when the set keeps all.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainLabels
func (k Keys) RetainLabels(labels map[string]string) map[string]string {
	if !k.pruneLabels {
		return labels
	}

	return retain(labels, k.labels)
}

// RetainAnnotations returns the annotations that the set keeps, or annotations itself when the set keeps all.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.RetainAnnotations
func (k Keys) RetainAnnotations(annotations map[string]string) map[string]string {
	if !k.pruneAnnotations {
		return annotations
	}

	return retain(annotations, k.annotations)
}

// retain returns the entries of values that keys name, and nil for nil values.
// NVSentinel: commons/pkg/nodecache/keys.go: retain
func retain(values map[string]string, keys map[string]struct{}) map[string]string {
	if values == nil {
		return nil
	}

	kept := make(map[string]string, len(keys))

	for key := range keys {
		if value, present := values[key]; present {
			kept[key] = value
		}
	}

	return kept
}

// addMetadataPath records a path that starts at metadata.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.addMetadataPath
func (k *Keys) addMetadataPath(path []string) {
	if len(path) == 1 {
		k.keepWholeMetadata()

		return
	}

	switch path[1] {
	case labelsSegment:
		addMapKey(path, &k.pruneLabels, k.AddLabel)
	case annotationsSegment:
		addMapKey(path, &k.pruneAnnotations, k.AddAnnotation)
	}
}

// addStatusPath records a path that starts at status: the whole status, or its top field.
func (k *Keys) addStatusPath(path []string) {
	if len(path) == 1 {
		k.wholeStatus = true

		return
	}

	k.statusFields[path[1]] = struct{}{}
}

// addMapKey records a path into one map: the whole map, or one key of it.
// NVSentinel: commons/pkg/nodecache/keys.go: addMapKey
func addMapKey(path []string, prune *bool, addKey func(string)) {
	if len(path) == 2 {
		*prune = false

		return
	}

	addKey(path[2])
}

// keepWholeMetadata keeps every label and every annotation.
// NVSentinel: commons/pkg/nodecache/keys.go: Keys.keepWholeMetadata
func (k *Keys) keepWholeMetadata() {
	k.pruneLabels = false
	k.pruneAnnotations = false
}
