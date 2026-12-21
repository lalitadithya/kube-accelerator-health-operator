package kubeclient

// NVSentinel: commons/pkg/kubeclient/nodepatch.go

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// NodeMergePatch returns an RFC 7386 merge patch of the labels, annotations, taints and cordon, or nil for no change.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodeMergePatch
func NodeMergePatch(original, modified *v1.Node) ([]byte, error) {
	originalProjection := projectNodePatchableFields(original)
	modifiedProjection := projectNodePatchableFields(modified)

	specChanged := !reflect.DeepEqual(original.Spec.Taints, modified.Spec.Taints) ||
		original.Spec.Unschedulable != modified.Spec.Unschedulable
	if specChanged {
		modifiedProjection.ResourceVersion = original.ResourceVersion
	}

	keepMaps := map[string]bool{
		"labels":      original.Labels != nil || modified.Labels != nil,
		"annotations": original.Annotations != nil || modified.Annotations != nil,
	}

	originalJSON, err := patchProjectionJSON(originalProjection, keepMaps)
	if err != nil {
		return nil, fmt.Errorf("marshal original patch projection for node %q: %w", original.Name, err)
	}

	modifiedJSON, err := patchProjectionJSON(modifiedProjection, keepMaps)
	if err != nil {
		return nil, fmt.Errorf("marshal modified patch projection for node %q: %w", original.Name, err)
	}

	patch, err := strategicpatch.CreateTwoWayMergePatch(originalJSON, modifiedJSON, v1.Node{})
	if err != nil {
		return nil, fmt.Errorf("build strategic merge patch for node %q: %w", original.Name, err)
	}

	if bytes.Equal(patch, []byte("{}")) {
		return nil, nil
	}

	return patch, nil
}

// VersionedNodeMergePatch returns NodeMergePatch of original and modified, with the resourceVersion of original in it.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.mergePatch
func VersionedNodeMergePatch(original, modified *v1.Node) ([]byte, error) {
	patch, err := NodeMergePatch(original, modified)
	if err != nil || patch == nil {
		return patch, err
	}

	decoder := json.NewDecoder(bytes.NewReader(patch))
	decoder.UseNumber()

	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("decode merge patch for node %q: %w", original.Name, err)
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
		document["metadata"] = metadata
	}

	metadata["resourceVersion"] = original.ResourceVersion

	return json.Marshal(document)
}

// patchProjectionJSON marshals a projection, and keeps the metadata maps that keepMaps names, also when they are empty.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: patchProjectionJSON
func patchProjectionJSON(projection *v1.Node, keepMaps map[string]bool) ([]byte, error) {
	raw, err := json.Marshal(projection)
	if err != nil {
		return nil, err
	}

	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, err
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
	}

	for field, keep := range keepMaps {
		if !keep {
			continue
		}

		if _, present := metadata[field]; !present {
			metadata[field] = map[string]any{}
		}
	}

	if len(metadata) > 0 {
		document["metadata"] = metadata
	}

	return json.Marshal(document)
}

// projectNodePatchableFields returns a Node with only the fields that a patch can change.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: projectNodePatchableFields
func projectNodePatchableFields(node *v1.Node) *v1.Node {
	return &v1.Node{
		Labels:      node.Labels,
		Annotations: node.Annotations,
		Spec: v1.NodeSpec{
			Taints:        node.Spec.Taints,
			Unschedulable: node.Spec.Unschedulable,
		},
	}
}
