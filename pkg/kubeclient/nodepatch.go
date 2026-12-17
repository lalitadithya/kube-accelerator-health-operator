package kubeclient

// In this file, each call sends one request, with no retry: a pass returns the error, and the rate limiter of its
// controller runs the pass again.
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

// unconfirmedVersion is the pending version of a Node after a write that failed, but that can have landed. No cache
// has it, so the next Current reads the Node from the API server.
const unconfirmedVersion = ""

// NodePatcher writes changes to Nodes as merge patches. It sends one request for each call, and returns the error of a
// failed request. It reads a Node from the API server when the cache does not show its last write yet. The zero value
// is ready to use.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher
type NodePatcher struct {
	pendingVersions sync.Map // node name to the resourceVersion that the cache must reach

	// Versioned puts the resourceVersion of the Node that mutate saw in each patch, also in a patch of labels or
	// annotations only. Such a patch gets a conflict when the Node changed after that copy, or when someone deleted and
	// created the Node again. Set Versioned before the first Patch.
	Versioned bool

	// FieldManager is the field manager of the patches: the name of the controller. Set it before the first Patch.
	FieldManager string
}

// Patch runs mutate on a copy of the Node that Current returns, and writes only the difference as a merge patch. It
// reports whether it wrote a change. It does not try again. After a conflict, or a failure that a retry can fix, the
// next Current reads the Node from the API server. The next call then runs mutate on that Node.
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
		// A conflict says that current is stale. A request that lost its connection can land and lose its response.
		if IsRetryableNodePatchError(err) {
			p.pendingVersions.Store(nodeName, unconfirmedVersion)
		}

		return false, fmt.Errorf("patch node %q: %w", nodeName, err)
	}

	p.pendingVersions.Store(nodeName, updated.ResourceVersion)

	return true, nil
}

// Current returns cached, unless the patcher needs to confirm that the cache shows its last patch, or a failed patch
// that can have landed. Then, and for a nil cached, it reads the Node from the API server, once.
//
// Use Current to decide from a Node that the patcher can have just written: the informer shows a write some time after
// it returns. Callers that share a patcher must serialize, for one node, the read of the cache and the call of Current
// or Patch. A newer read of the cache can confirm the pending version, and so make an earlier read stale.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodePatcher.Current
func (p *NodePatcher) Current(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	return p.currentNode(ctx, nodes, nodeName, cached)
}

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

	// Another writer can move the node past the recorded version before the next read of the cache. A cache at the live
	// version has also caught up.
	if cacheAtVersion(cached, current.ResourceVersion) {
		p.pendingVersions.CompareAndDelete(nodeName, writtenVersionValue)
	}

	return current, nil
}

// mergePatch returns NodeMergePatch of original and modified. With Versioned, a patch that is not nil also carries the
// resourceVersion of original.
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

// NVSentinel: commons/pkg/kubeclient/nodepatch.go: cacheAtVersion
func cacheAtVersion(cached *v1.Node, version string) bool {
	return cached != nil && version != "" && cached.ResourceVersion == version
}

// IsRetryableNodePatchError reports whether a Node read or patch that failed with err can succeed at another attempt.
// That includes a request that lost its connection, for example when the API server restarts or a load balancer drops
// it. Such a patch can land anyway.
//
// A Node patch can run again: a merge patch that lands twice has the effect of one. A change of taints or of the cordon
// carries the resourceVersion of the Node that mutate saw. So the next patch after a landed write gets a conflict, or
// finds the write in the live Node that Current reads.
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

// NodeMergePatch returns an RFC 7386 JSON merge patch of the changes to labels, annotations, taints, and unschedulable.
// It returns a nil patch when the two Nodes agree, so callers can skip the write.
//
// The diff compares only these fields of the two Nodes, so an informer projection cannot patch its gaps over the live
// Node. The patch carries the taints only when the caller changed them, so the empty spec of a projection cannot erase
// them.
// NVSentinel: commons/pkg/kubeclient/nodepatch.go: NodeMergePatch
func NodeMergePatch(original, modified *v1.Node) ([]byte, error) {
	originalProjection := projectNodePatchableFields(original)
	modifiedProjection := projectNodePatchableFields(modified)

	specChanged := !reflect.DeepEqual(original.Spec.Taints, modified.Spec.Taints) ||
		original.Spec.Unschedulable != modified.Spec.Unschedulable
	if specChanged {
		// A merge patch replaces a list, such as the taints, as a whole. The resourceVersion makes the API server refuse
		// a patch that comes from a stale list.
		modifiedProjection.ResourceVersion = original.ResourceVersion
	}

	// A map that one side carries stays on both sides (see patchProjectionJSON).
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
//
// ObjectMeta tags both maps omitempty, so an empty map marshals as an absent field. CreateTwoWayMergePatch takes that
// for a removed map, and emits "labels": null, which deletes every label of the live Node. That also deletes labels
// that the projection never had, such as the hostname and the zone. A map that both sides carry gives a removal per
// entry instead. A map that no side carries stays absent: on one side only, it costs a request that writes nothing.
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

// projectNodePatchableFields returns a Node with only the fields that a patch can change, so that mutate cannot patch
// other fields.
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
