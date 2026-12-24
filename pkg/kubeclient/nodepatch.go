package kubeclient

// NVSentinel: commons/pkg/kubeclient/nodepatch.go

import (
	"bytes"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// VersionedNodeMergePatch returns a merge patch of the labels, taints and cordon with the resourceVersion, or nil.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodeMergePatch
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.mergePatch
func VersionedNodeMergePatch(original, modified *corev1.Node) ([]byte, error) {
	keepLabels := original.Labels != nil || modified.Labels != nil

	originalJSON, err := patchProjectionJSON(projectNodePatchableFields(original), keepLabels)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the cached fields of node %q: %w", original.Name, err)
	}

	modifiedJSON, err := patchProjectionJSON(projectNodePatchableFields(modified), keepLabels)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the new fields of node %q: %w", original.Name, err)
	}

	patch, err := strategicpatch.CreateTwoWayMergePatch(originalJSON, modifiedJSON, corev1.Node{})
	if err != nil {
		return nil, fmt.Errorf("failed to build the merge patch of node %q: %w", original.Name, err)
	}

	if bytes.Equal(patch, []byte("{}")) {
		return nil, nil
	}

	decoder := json.NewDecoder(bytes.NewReader(patch))
	decoder.UseNumber()

	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("failed to decode the merge patch of node %q: %w", original.Name, err)
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
		document["metadata"] = metadata
	}

	metadata["resourceVersion"] = original.ResourceVersion

	versioned, err := json.Marshal(document)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the merge patch of node %q: %w", original.Name, err)
	}

	return versioned, nil
}

// patchProjectionJSON marshals a projection, and keeps its labels map when keepLabels is true, also when it is empty.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: patchProjectionJSON
func patchProjectionJSON(projection *corev1.Node, keepLabels bool) ([]byte, error) {
	raw, err := json.Marshal(projection)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the projection: %w", err)
	}

	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, fmt.Errorf("failed to decode the projection: %w", err)
	}

	metadata, _ := document["metadata"].(map[string]any)
	if metadata == nil {
		metadata = map[string]any{}
	}

	if _, present := metadata["labels"]; keepLabels && !present {
		metadata["labels"] = map[string]any{}
	}

	if len(metadata) > 0 {
		document["metadata"] = metadata
	}

	encoded, err := json.Marshal(document)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the projection: %w", err)
	}

	return encoded, nil
}

// projectNodePatchableFields returns a Node with only the fields that a patch can change.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: projectNodePatchableFields
func projectNodePatchableFields(node *corev1.Node) *corev1.Node {
	return &corev1.Node{
		Labels: node.Labels,
		Spec: corev1.NodeSpec{
			Taints:        node.Spec.Taints,
			Unschedulable: node.Spec.Unschedulable,
		},
	}
}
