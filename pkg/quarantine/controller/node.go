package controller

import (
	"context"
	stderrors "errors"
	"fmt"
	"sync"

	"golang.org/x/sync/semaphore"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// nodeClient reads the Nodes from the informer cache of the manager, and patches each Node one update at a time. It
// ports the Node part of the FaultQuarantineClient of fault-quarantine.
type nodeClient struct {
	nodes       typedcorev1.NodeInterface
	cache       client.Reader
	nodeLocks   sync.Map // map[string]*semaphore.Weighted, with one permit for each node
	nodePatcher kubeclient.NodePatcher
}

// TransformNode is the transform of the Node informer. It removes the status, which holds most of the bytes of a Node,
// and the managed fields. The rules cannot read them. It ports the transform of the node cache of NVSentinel.
func TransformNode(obj any) (any, error) {
	node, ok := obj.(*v1.Node)
	if !ok {
		return nil, fmt.Errorf("expected node object, got %T", obj)
	}

	nodecache.StripForRules(node)

	return node, nil
}

// ErrNodeReplaced is the error of UpdateNode for a Node that has another UID than the one of WithNodeUID: someone
// deleted the Node and created it again with the same name.
var ErrNodeReplaced = stderrors.New("the node was created again with the same name")

// nodeUIDKey is the context key of WithNodeUID.
type nodeUIDKey struct{}

// WithNodeUID returns ctx for the updates of the Node with uid. UpdateNode then checks the UID at each attempt, also at
// a retry after a conflict. For another UID, it returns ErrNodeReplaced.
func WithNodeUID(ctx context.Context, uid types.UID) context.Context {
	return context.WithValue(ctx, nodeUIDKey{}, uid)
}

// UpdateNode patches the Node with updateFn, one update at a time for each Node. The patch starts from the Node of the
// cache. For a ctx of WithNodeUID, UpdateNode checks the UID of the Node.
func (c *nodeClient) UpdateNode(ctx context.Context, nodeName string, updateFn func(*v1.Node) error) error {
	value, _ := c.nodeLocks.LoadOrStore(nodeName, semaphore.NewWeighted(1))
	lock := value.(*semaphore.Weighted)

	if err := lock.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("wait to update node %q: %w", nodeName, err)
	}
	defer lock.Release(1)

	cached, mutate := c.cachedNodeForPatch(ctx, nodeName), updateFn
	if uid, ok := ctx.Value(nodeUIDKey{}).(types.UID); ok {
		if cached != nil && cached.UID != uid {
			cached = nil // the cache can still have the earlier Node, so the patcher reads the Node from the API server
		}

		mutate = func(node *v1.Node) error {
			if node.UID != uid {
				return fmt.Errorf("node %s has the UID %s, not %s: %w", nodeName, node.UID, uid, ErrNodeReplaced)
			}

			return updateFn(node)
		}
	}

	changed, err := c.nodePatcher.Patch(
		ctx,
		c.nodes,
		nodeName,
		cached,
		mutate,
	)
	if err != nil {
		return err
	}

	if changed {
		klog.FromContext(ctx).V(4).Info("Patched node", "node", nodeName)
	}

	return nil
}

// GetNode returns the Node of the cache for the decisions of a pass. When the patcher cannot confirm that the cache
// has its last write, GetNode reads the Node from the API server. It strips that Node as the informer does.
func (c *nodeClient) GetNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	value, found := c.nodeLocks.Load(nodeName)
	if !found {
		// UpdateNode adds the lock before its first write to this node.
		return c.cachedNode(ctx, nodeName)
	}

	// The lock keeps out UpdateNode between this read of the cache and Current. Else another caller with a newer
	// snapshot of the cache can acknowledge the pending version between the two reads.
	lock := value.(*semaphore.Weighted)
	if err := lock.Acquire(ctx, 1); err != nil {
		return nil, fmt.Errorf("wait to read node %q: %w", nodeName, err)
	}
	defer lock.Release(1)

	cached, err := c.cachedNode(ctx, nodeName)
	if err != nil {
		return nil, err
	}

	node, err := c.nodePatcher.Current(ctx, c.nodes, nodeName, cached)
	if err != nil {
		return nil, err
	}

	if node != cached {
		nodecache.StripForRules(node)
	}

	return node, nil
}

// GetNodeDirect reads the Node from the API server. It strips the status and the managed fields as the informer does,
// so a rule sees the same Node from both.
func (c *nodeClient) GetNodeDirect(ctx context.Context, name string) (*v1.Node, error) {
	node, err := c.nodes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	node = node.DeepCopy()
	nodecache.StripForRules(node)

	return node, nil
}

// cachedNode returns a copy of the Node of the informer cache.
func (c *nodeClient) cachedNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node := &v1.Node{}
	if err := c.cache.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, err
	}

	return node, nil
}

// cachedNodeForPatch returns the Node of the cache, or nil when the cache does not have it.
func (c *nodeClient) cachedNodeForPatch(ctx context.Context, nodeName string) *v1.Node {
	node, err := c.cachedNode(ctx, nodeName)
	if err != nil {
		return nil
	}

	return node
}
