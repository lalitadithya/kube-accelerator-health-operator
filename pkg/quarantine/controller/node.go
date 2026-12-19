package controller

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"golang.org/x/sync/semaphore"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	// keys are the label and annotation keys that the cache keeps (see NodeKeys). A Node from the API server keeps the
	// same keys, so a rule sees the same Node from both.
	keys nodecache.Keys
}

// UpdateNode patches the Node with updateFn, one update at a time for each Node. The patch starts from the Node of the
// cache, or from the live Node while the cache lags a write of the stage. It also starts from the live Node when the
// Node of the cache lacks a label of labels, the label keys of a record: updateFn can remove such a label (see
// withRecordedLabels). It sends one patch: a conflict returns the error, and the next pass reads the live Node.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.UpdateNode
func (c *nodeClient) UpdateNode(ctx context.Context, nodeName string, labels []string,
	updateFn func(*v1.Node) error) error {
	value, _ := c.nodeLocks.LoadOrStore(nodeName, semaphore.NewWeighted(1))
	lock := value.(*semaphore.Weighted)

	if err := lock.Acquire(ctx, 1); err != nil {
		return fmt.Errorf("wait to update node %q: %w", nodeName, err)
	}
	defer lock.Release(1)

	changed, err := c.nodePatcher.Patch(
		ctx,
		c.nodes,
		nodeName,
		c.cachedNodeForPatch(ctx, nodeName, labels),
		updateFn,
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
// has its last write, GetNode reads the Node from the API server. It keeps the part of that Node that the informer
// keeps.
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
		node = cachedNode(node, c.keys)
	}

	return node, nil
}

// GetNodeDirect reads the Node from the API server. It keeps the part of the Node that the informer keeps, so a rule
// sees the same Node from both.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.GetNodeDirect
func (c *nodeClient) GetNodeDirect(ctx context.Context, name string) (*v1.Node, error) {
	node, err := c.nodes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	return cachedNode(node, c.keys), nil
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

// cachedNodeForPatch returns the Node of the cache, or nil when the cache does not have it, or when it lacks a label of
// labels. For nil, the patcher reads the Node from the API server.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.cachedNodeForPatch
func (c *nodeClient) cachedNodeForPatch(ctx context.Context, nodeName string, labels []string) *v1.Node {
	node, err := c.cachedNode(ctx, nodeName)
	if err != nil || lacksLabel(node, labels) {
		return nil
	}

	return node
}

// withRecordedLabels returns node with the labels of keys, the label keys of a record, that the Node has. The cache
// keeps the labels of the policies and the labels that the field manager of the stage owns. A record can name a label
// that is in neither: an earlier policy set it, and another field manager changed it later. When node lacks a label of
// keys, withRecordedLabels reads the Node from the API server. Else it reads nothing. It returns a nil Node and no
// error when the Node is gone.
//
// The cache gets no event for a change of such a label, so the next pass of another cause repairs it.
func (c *nodeClient) withRecordedLabels(ctx context.Context, node *v1.Node, keys []string) (*v1.Node, error) {
	if !lacksLabel(node, keys) {
		return node, nil
	}

	live, err := c.nodes.Get(ctx, node.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read node %s: %w", node.Name, err)
	}

	return cachedNode(live, c.keys, keys...), nil
}

// lacksLabel reports whether node has no label with a key of keys.
func lacksLabel(node *v1.Node, keys []string) bool {
	return slices.ContainsFunc(keys, func(key string) bool {
		_, found := node.Labels[key]

		return !found
	})
}

// recordedLabels returns the keys of the labels of the quarantine q, or nil for a nil q.
func recordedLabels(q *v1alpha1.QuarantineStatus) []string {
	if q == nil {
		return nil
	}

	keys := make([]string, 0, len(q.Labels))
	for _, label := range q.Labels {
		keys = append(keys, label.Key)
	}

	return keys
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

// nodeForExecute returns the Node of step 4: the Node of nodeForPass, with the labels of the recorded quarantine that
// the Node has. The repair and the release compare these labels with the record (see withRecordedLabels). It returns a
// nil Node and no error when the Node is gone.
func (r *Reconciler) nodeForExecute(ctx context.Context, incident *v1alpha1.Incident) (*v1.Node, error) {
	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil || node == nil {
		return nil, err
	}

	return r.nodes.withRecordedLabels(ctx, node, recordedLabels(incident.Status.Quarantine))
}

// queueDeletedNode queues the Incident of a deleted Node: a deleted Incident with no Node needs no finalizer.
func queueDeletedNode(
	_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	q.Add(stage.IncidentRequest(e.Object.GetName()))
}

// queueChangedNode queues the Incident of a Node that lost a part of a quarantine: its cordon, a taint or the value of
// a taint, or a label or the value of a label. The pass applies such a part again. A Node that someone created again
// with the same name needs no pass of its own: the TTL controller deletes the Incident of the earlier Node.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: nodeChangeQueuesPass
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.detectAndHandleManualUncordon
func queueChangedNode(
	_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	oldNode, oldOK := e.ObjectOld.(*v1.Node)
	newNode, newOK := e.ObjectNew.(*v1.Node)

	if !oldOK || !newOK || (oldNode.Spec.Unschedulable && !newNode.Spec.Unschedulable) ||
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
