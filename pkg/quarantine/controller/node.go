package controller

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"sync"

	"golang.org/x/sync/semaphore"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// nodeClient reads the Nodes from the informer cache of the manager, and
// patches them one update at a time for each Node. It is the Node part of the
// FaultQuarantineClient of the fault-quarantine of NVSentinel.
type nodeClient struct {
	nodes       typedcorev1.NodeInterface
	cache       client.Reader
	nodeLocks   sync.Map // map[string]*semaphore.Weighted, one permit per node
	nodePatcher kubeclient.NodePatcher
}

// TransformNode is the transform of the Node informer. The status is the bulk
// of the bytes of a Node, and the rules cannot read it. It is the transform of
// the node cache of NVSentinel, which also prunes the labels and the
// annotations of a Node to the keys that the rules read.
func TransformNode(obj any) (any, error) {
	node, ok := obj.(*v1.Node)
	if !ok {
		return nil, fmt.Errorf("expected node object, got %T", obj)
	}

	node.Status = v1.NodeStatus{}
	node.ManagedFields = nil

	return node, nil
}

// ErrNodeReplaced is the error of UpdateNode for a Node that has another UID than the one of WithNodeUID: someone
// deleted the Node and created it again with the same name.
var ErrNodeReplaced = stderrors.New("the node was created again with the same name")

type nodeUIDKey struct{}

// WithNodeUID returns ctx for the updates of the Node with uid. UpdateNode then checks the UID of the Node that it
// changes on each attempt, also on a retry after a conflict, and returns ErrNodeReplaced for another UID.
func WithNodeUID(ctx context.Context, uid types.UID) context.Context {
	return context.WithValue(ctx, nodeUIDKey{}, uid)
}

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
			cached = nil // the cache can still hold an earlier Node, so the patcher reads the Node from the API server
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

// GetNode returns the informer node for quarantine decisions. While the patcher cannot confirm
// that the cache has caught up, it reads the live node and strips its status as the informer does.
func (c *nodeClient) GetNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	value, found := c.nodeLocks.Load(nodeName)
	if !found {
		// UpdateNode installs the lock before its first write to this node.
		return c.cachedNode(ctx, nodeName)
	}

	// Another caller with a newer cache snapshot could acknowledge the pending
	// version between this cache read and Current. Serialize both with UpdateNode.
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
		node.Status = v1.NodeStatus{}
	}

	return node, nil
}

// GetNodeDirect retrieves current node metadata and spec from the API server.
//
// Status is stripped, as it is on the cached view, so a rule sees the same
// shape either way.
func (c *nodeClient) GetNodeDirect(ctx context.Context, name string) (*v1.Node, error) {
	node, err := c.nodes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	node = node.DeepCopy()
	node.Status = v1.NodeStatus{}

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

func (c *nodeClient) cachedNodeForPatch(ctx context.Context, nodeName string) *v1.Node {
	node, err := c.cachedNode(ctx, nodeName)
	if err != nil {
		return nil
	}

	return node
}

// quarantineNode applies the taints, the cordon and the labels of the quarantine q to node, which an UpdateNode
// mutator holds. It is QuarantineNode of the FaultQuarantineClient of NVSentinel, with no annotation: the status of
// the Incident records the quarantine.
func quarantineNode(ctx context.Context, node *v1.Node, q *v1alpha1.QuarantineStatus) error {
	if len(q.Taints) > 0 {
		if err := applyTaints(ctx, node, q.Taints, node.Name); err != nil {
			return fmt.Errorf("failed to apply taints to node %s: %w", node.Name, err)
		}
	}

	if q.Cordoned {
		handleCordon(ctx, node, node.Name)
	}

	if len(q.Labels) > 0 {
		labelsToApply := make(map[string]string, len(q.Labels))
		for _, label := range q.Labels {
			labelsToApply[label.Key] = label.Value
		}

		applyLabels(ctx, node, labelsToApply, node.Name)
	}

	return nil
}

type taintIdentity struct {
	key    string
	effect string
}

func applyTaints(
	ctx context.Context, node *v1.Node, taints []v1alpha1.AppliedTaint, nodename string,
) error {
	logger := klog.FromContext(ctx)

	existingTaints := make(map[taintIdentity]int, len(node.Spec.Taints))

	uniqueTaints := node.Spec.Taints[:0]
	for _, taint := range node.Spec.Taints {
		identity := taintIdentity{key: taint.Key, effect: string(taint.Effect)}
		if _, exists := existingTaints[identity]; exists {
			continue
		}

		existingTaints[identity] = len(uniqueTaints)
		uniqueTaints = append(uniqueTaints, taint)
	}

	node.Spec.Taints = uniqueTaints

	for _, taintConfig := range taints {
		identity := taintIdentity{key: taintConfig.Key, effect: string(taintConfig.Effect)}
		if index, exists := existingTaints[identity]; exists {
			if node.Spec.Taints[index].Value != taintConfig.Value {
				logger.V(2).Info("Updating node taint", "node", nodename, "taintConfig", taintConfig)
				node.Spec.Taints[index].Value = taintConfig.Value
			}

			continue
		}

		logger.V(2).Info("Tainting node", "node", nodename, "taintConfig", taintConfig)

		existingTaints[identity] = len(node.Spec.Taints)
		node.Spec.Taints = append(node.Spec.Taints, v1.Taint{
			Key:    taintConfig.Key,
			Value:  taintConfig.Value,
			Effect: taintConfig.Effect,
		})
	}

	return nil
}

func handleCordon(ctx context.Context, node *v1.Node, nodename string) {
	logger := klog.FromContext(ctx)

	if node.Spec.Unschedulable {
		logger.V(4).Info("Node already cordoned; preserving cordon while applying updates", "node", nodename)

		return
	}

	logger.V(2).Info("Cordoning node", "node", nodename)

	node.Spec.Unschedulable = true
}

func applyLabels(
	ctx context.Context, node *v1.Node, labels map[string]string, nodename string,
) {
	if node.Labels == nil {
		node.Labels = make(map[string]string)
	}

	klog.FromContext(ctx).V(4).Info("Adding labels on node", "node", nodename)

	maps.Copy(node.Labels, labels)
}
