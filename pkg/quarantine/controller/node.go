package controller

import (
	"context"
	stderrors "errors"
	"fmt"
	"slices"
	"sync"

	"golang.org/x/sync/semaphore"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// nodeClient reads the Nodes from the informer cache of the manager, and patches each Node one update at a time. It
// has only the Node methods.
//
// Exception to the server-side apply: one merge patch with the field manager of the stage changes the cordon, the
// taints and the labels of a quarantine. The taints are an atomic list, so an apply of the taints removes the taints of
// the other writers. An apply of the cordon and the labels needs a second Node update for the taints. Also, an apply
// can remove only the fields that the stage owns, and the release removes what the record holds. A patch that changes
// the taints or the cordon has the resourceVersion of the Node that the pass read.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient
type nodeClient struct {
	nodes       typedcorev1.NodeInterface
	cache       client.Reader
	nodeLocks   sync.Map // map[string]*semaphore.Weighted, with one permit for each node
	nodePatcher kubeclient.NodePatcher
}

// TransformNode is the transform of the Node informer. It removes the status, which holds most of the bytes of a Node,
// and the managed fields. The rules cannot read them. It keeps all the labels and the annotations.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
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
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: ErrNodeReplaced
var ErrNodeReplaced = stderrors.New("the node was created again with the same name")

// nodeUIDKey is the context key of WithNodeUID.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: nodeUIDKey
type nodeUIDKey struct{}

// WithNodeUID returns ctx for the updates of the Node with uid. UpdateNode then checks the UID of the Node that it
// patches. For another UID, it returns ErrNodeReplaced.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: WithNodeUID
func WithNodeUID(ctx context.Context, uid types.UID) context.Context {
	return context.WithValue(ctx, nodeUIDKey{}, uid)
}

// UpdateNode patches the Node with updateFn, one update at a time for each Node. The patch starts from the Node of the
// cache, or from the live Node while the cache lags a write of the stage. For a ctx of WithNodeUID, UpdateNode checks
// the UID of the Node. It sends one patch: a conflict returns the error, and the next pass reads the live Node.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.UpdateNode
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
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetNode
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
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.GetNodeDirect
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
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.GetNode
func (c *nodeClient) cachedNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node := &v1.Node{}
	if err := c.cache.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, err
	}

	return node, nil
}

// cachedNodeForPatch returns the Node of the cache, or nil when the cache does not have it.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.cachedNodeForPatch
func (c *nodeClient) cachedNodeForPatch(ctx context.Context, nodeName string) *v1.Node {
	node, err := c.cachedNode(ctx, nodeName)
	if err != nil {
		return nil
	}

	return node
}

// nodeForPass returns the Node from the cache. It reads a Node that the cache does not have yet, such as a new Node,
// from the API server, and then live is true. It returns a nil Node and no error when the Node is gone.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.nodeForPass
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.liveNode
func (r *Reconciler) nodeForPass(ctx context.Context, name string) (node *v1.Node, live bool, err error) {
	node, err = r.nodes.GetNode(ctx, name)
	if err == nil {
		return node, false, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	node, err = r.nodes.GetNodeDirect(ctx, name)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).V(4).Info("No node to quarantine", "node", name)

		return nil, true, nil
	}

	if err != nil {
		return nil, true, fmt.Errorf("failed to read node %s: %w", name, err)
	}

	return node, true, nil
}

// queueDeletedNode queues the Incident of a deleted Node: a deleted Incident with no Node needs no finalizer.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}

// queueChangedNode queues the Incident of a Node that lost a part of a quarantine: its cordon, a taint or the value of
// a taint, or a label or the value of a label. The pass applies such a part again. It also queues the Incident of a
// Node that someone created again with the same name: a relist delivers it as an update.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.detectAndHandleManualUncordon
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*v1.Node)
	newNode, newOK := e.ObjectNew.(*v1.Node)

	if !oldOK || !newOK || stage.NodeReplaced(e) ||
		(oldNode.Spec.Unschedulable && !newNode.Spec.Unschedulable) ||
		lostTaint(oldNode, newNode) || lostLabel(oldNode, newNode) {
		q.Add(stage.IncidentRequest(e.ObjectNew.GetName()))
	}
}

// lostTaint reports whether newNode lacks a taint of oldNode with its key, its effect and its value.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.detectAndHandleManualUntaint
func lostTaint(oldNode, newNode *v1.Node) bool {
	return slices.ContainsFunc(oldNode.Spec.Taints, func(old v1.Taint) bool {
		return !slices.ContainsFunc(newNode.Spec.Taints, func(t v1.Taint) bool {
			return t.Key == old.Key && t.Effect == old.Effect && t.Value == old.Value
		})
	})
}

// lostLabel reports whether newNode lacks a label of oldNode, or has it with another value.
func lostLabel(oldNode, newNode *v1.Node) bool {
	for key, value := range oldNode.Labels {
		if newValue, found := newNode.Labels[key]; !found || newValue != value {
			return true
		}
	}

	return false
}
