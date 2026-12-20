package kubeclient

// NVSentinel: commons/pkg/kubeclient/nodepatch.go

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

// unconfirmedVersion is the pending version of a Node after a failed write that can have landed: no cache has it.
const unconfirmedVersion = ""

// NodePatcher writes changes to Nodes as merge patches, with one request for each call; its zero value is ready to use.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher
type NodePatcher struct {
	// pendingVersions maps a node name to the resourceVersion that the cache must reach.
	pendingVersions sync.Map

	// Versioned puts the resourceVersion of the Node that mutate saw in each patch, also of labels or annotations only.
	Versioned bool

	// FieldManager is the field manager of the patches: the name of the controller.
	FieldManager string
}

// Patch runs mutate on a copy of the Node of Current, writes the difference as a merge patch, and reports a change.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Patch
func (p *NodePatcher) Patch(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
	mutate func(*v1.Node) error,
) (bool, error) {
	current, err := p.Current(ctx, nodes, nodeName, cached)
	if err != nil {
		return false, err
	}

	desired := current.DeepCopy()

	if err := mutate(desired); err != nil {
		return false, fmt.Errorf("mutate node %q: %w", nodeName, err)
	}

	patch, err := p.mergePatch(current, desired)
	if err != nil {
		return false, fmt.Errorf("build merge patch for node %q: %w", nodeName, err)
	}

	if patch == nil {
		return false, nil
	}

	updated, err := nodes.Patch(ctx, nodeName, types.MergePatchType, patch,
		metav1.PatchOptions{FieldManager: p.FieldManager})
	if err != nil {
		if IsRetryableNodePatchError(err) {
			p.pendingVersions.Store(nodeName, unconfirmedVersion)
		}

		return false, fmt.Errorf("patch node %q: %w", nodeName, err)
	}

	p.pendingVersions.Store(nodeName, updated.ResourceVersion)

	return true, nil
}

// Current returns cached, or the Node of the API server when cached is nil or can lack a write of the patcher.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Current
func (p *NodePatcher) Current(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	return p.currentNode(ctx, nodes, nodeName, cached)
}

// currentNode does the work of Current, and drops the pending version that the cache confirms.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.currentNode
func (p *NodePatcher) currentNode(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	writtenVersionValue, hasPendingWrite := p.pendingVersions.Load(nodeName)
	if !hasPendingWrite {
		if cached != nil {
			return cached, nil
		}

		current, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get node %q from API server: %w", nodeName, err)
		}

		return current, nil
	}

	writtenVersion, _ := writtenVersionValue.(string)
	if cacheAtVersion(cached, writtenVersion) {
		p.pendingVersions.CompareAndDelete(nodeName, writtenVersionValue)

		return cached, nil
	}

	current, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("refresh node %q while pending write is not in cache: %w", nodeName, err)
	}

	if cacheAtVersion(cached, current.ResourceVersion) {
		p.pendingVersions.CompareAndDelete(nodeName, writtenVersionValue)
	}

	return current, nil
}

// mergePatch returns NodeMergePatch of original and modified, with the resourceVersion of original when Versioned.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.mergePatch
func (p *NodePatcher) mergePatch(original, modified *v1.Node) ([]byte, error) {
	patch, err := NodeMergePatch(original, modified)
	if err != nil || patch == nil || !p.Versioned {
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

// cacheAtVersion reports whether cached is at version, which must not be empty.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: cacheAtVersion
func cacheAtVersion(cached *v1.Node, version string) bool {
	return cached != nil && version != "" && cached.ResourceVersion == version
}

// IsRetryableNodePatchError reports whether a Node read or patch that failed with err can succeed at another attempt.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: IsRetryableNodePatchError
func IsRetryableNodePatchError(err error) bool {
	return errors.IsConflict(err) ||
		errors.IsServerTimeout(err) ||
		errors.IsTooManyRequests(err) ||
		errors.IsTimeout(err) ||
		errors.IsServiceUnavailable(err) ||
		utilnet.IsConnectionReset(err) ||
		utilnet.IsProbableEOF(err) ||
		utilnet.IsHTTP2ConnectionLost(err) ||
		utilnet.IsConnectionRefused(err)
}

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
