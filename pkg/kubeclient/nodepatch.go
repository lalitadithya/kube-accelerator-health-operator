package kubeclient

// This file ports commons/pkg/kubeclient/nodepatch.go of NVSentinel.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/apimachinery/pkg/util/wait"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/retry"
)

// NodePatcher writes changes to Nodes as merge patches. It retries a patch after a conflict or a transient failure.
// It reads a Node from the API server when the cache does not show its last write yet. The zero value is ready to use.
type NodePatcher struct {
	pendingVersions sync.Map // node name to the resourceVersion that the cache must reach

	// Versioned puts the resourceVersion of the Node that mutate saw in each patch, also in a patch of labels or
	// annotations only. Such a patch gets a conflict when the Node changed after that copy, or when someone deleted and
	// created the Node again. Set Versioned before the first Patch.
	Versioned bool
}

// Patch runs mutate on a copy of the Node that Current returns, and writes only the difference as a merge patch. It
// reports whether it wrote a change. After a conflict, Patch reads the Node from the API server and runs mutate again.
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

	changed := false

	err = RetryNodePatch(func() error {
		desired := current.DeepCopy()

		if err := mutate(desired); err != nil {
			return fmt.Errorf("mutate node %q: %w", nodeName, err)
		}

		patch, err := p.mergePatch(current, desired)
		if err != nil {
			return fmt.Errorf("build merge patch for node %q: %w", nodeName, err)
		}

		if patch == nil {
			return nil
		}

		updated, err := nodes.Patch(ctx, nodeName, types.MergePatchType, patch, metav1.PatchOptions{})
		if err == nil {
			p.pendingVersions.Store(nodeName, updated.ResourceVersion)

			changed = true

			return nil
		}

		if errors.IsConflict(err) {
			patchErr := err

			refreshed, err := nodes.Get(ctx, nodeName, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("refresh node %q after patch conflict: %w", nodeName, err)
			}

			current = refreshed
			// An earlier attempt can land and lose its response. When the retry has nothing to write, only this read
			// confirms the version of the Node.
			p.pendingVersions.Store(nodeName, refreshed.ResourceVersion)

			return fmt.Errorf("patch node %q: %w", nodeName, patchErr)
		}

		return fmt.Errorf("patch node %q: %w", nodeName, err)
	})
	if err != nil {
		return false, err
	}

	return changed, nil
}

// Current returns cached, unless the patcher needs to confirm that the cache shows its last patch, or its read after a
// conflict. Then, and for a nil cached, it reads the Node from the API server.
//
// Use Current to decide from a Node that the patcher can have just written: the informer shows a write some time after
// it returns. Callers that share a patcher must serialize, for one node, the read of the cache and the call of Current
// or Patch. A newer read of the cache can confirm the pending version, and so make an earlier read stale.
func (p *NodePatcher) Current(
	ctx context.Context,
	nodes typedcorev1.NodeInterface,
	nodeName string,
	cached *v1.Node,
) (*v1.Node, error) {
	var current *v1.Node

	err := RetryNodePatch(func() error {
		var err error

		current, err = p.currentNode(ctx, nodes, nodeName, cached)

		return err
	})
	if err != nil {
		return nil, err
	}

	return current, nil
}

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

func cacheAtVersion(cached *v1.Node, version string) bool {
	return cached != nil && version != "" && cached.ResourceVersion == version
}

// RetryNodePatch runs fn until it succeeds, fails for a reason that is not retryable, or uses all the steps of the
// backoff.
//
// [retry.OnError] returns the last retryable error in place of the error of a cancelled or expired context, and that
// error can be nil. RetryNodePatch then returns the error of fn, so that a cancelled attempt does not look like a
// completed write.
func RetryNodePatch(fn func() error) error {
	var lastErr error

	err := retry.OnError(NodePatchBackoff(), IsRetryableNodePatchError, func() error {
		lastErr = fn()

		return lastErr
	})

	if err == nil && lastErr != nil {
		return lastErr
	}

	return err
}

// NodePatchBackoff returns the backoff of [RetryNodePatch].
func NodePatchBackoff() wait.Backoff {
	return wait.Backoff{
		Steps:    10,
		Duration: 20 * time.Millisecond,
		Factor:   2,
		Jitter:   0.1,
	}
}

// IsRetryableNodePatchError reports whether a Node read or patch that failed with err can succeed at another attempt.
// That includes a request that lost its connection, for example when the API server restarts or a load balancer drops
// it.
//
// client-go retries such a request only for a read, because a write can land anyway. A Node patch can run again: a
// merge patch that lands twice has the effect of one. A change of taints or of the cordon carries the resourceVersion
// of the Node that mutate saw. So the retry of a landed write gets a conflict, and Patch reads the Node again.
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
