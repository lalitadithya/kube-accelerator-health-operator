package newnode

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
)

// The times and the size of the batches.
const (
	// newNodeBatchRetryDelay is the time after a failed end of a batch before the next try.
	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: newNodeBatchRetryDelay
	newNodeBatchRetryDelay = 5 * time.Second
	// newNodeBatchMinRequeue is the shortest requeue of a member of a batch.
	// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: newNodeBatchMinRequeue
	newNodeBatchMinRequeue = 100 * time.Millisecond
	// maxBatchNodes is the most nodes of a batch: a batch with this number of nodes ends at once.
	maxBatchNodes = 100
)

// batchKey identifies the batch of a node: its NewNode rule, and the value of the groupBy label of the rule.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: batchKey
type batchKey struct {
	// rule is the name of the NewNode rule, as policy/rule.
	rule string
	// labeled is true for a node with the groupBy label of the rule, and false with no groupBy or no label.
	labeled bool
	// value is the value of the groupBy label of the node.
	value string
}

// pendingBatch holds the nodes of one batch and the time at which the controller ends it.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: pendingBatch
type pendingBatch struct {
	// nodes maps the name of each member to the UID of the Node that joined, so a new Node with the name is no member.
	nodes map[string]types.UID
	// endTime is the time at which the batch ends, which names its ValidationRequest.
	endTime time.Time
	// retryAt is the earliest time of the next end after a failed end.
	retryAt time.Time
}

// frozen reports whether an end of the batch failed. The members of a frozen batch stay until the batch ends.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: pendingBatch.frozen
func (b *pendingBatch) frozen() bool {
	return !b.retryAt.IsZero()
}

// wakeTime returns the earliest time at which the batch can end.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: pendingBatch.wakeTime
func (b *pendingBatch) wakeTime() time.Time {
	if b.retryAt.After(b.endTime) {
		return b.retryAt
	}

	return b.endTime
}

// closed reports whether the batch takes no new member: it is frozen, or its end time is not in the future.
func (b *pendingBatch) closed() bool {
	return b.frozen() || !time.Now().Before(b.endTime)
}

// untilBatchWake returns the time until the batch of key can end, and at least newNodeBatchMinRequeue.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.untilBatchWake
func (r *Reconciler) untilBatchWake(key batchKey) time.Duration {
	return max(time.Until(r.batches[key].wakeTime()), newNodeBatchMinRequeue)
}

// addNodeToPendingBatch adds the node to the batch of key, or starts the batch, and returns the time of a wait or 0.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.addNodeToPendingBatch
func (r *Reconciler) addNodeToPendingBatch(ctx context.Context, node *corev1.Node, key batchKey) time.Duration {
	logger := klog.FromContext(ctx).WithValues("node", node.Name)
	nodeName := node.Name

	if oldKey, ok := r.pendingBatchOf(nodeName); ok {
		oldBatch := r.batches[oldKey]
		if oldBatch.nodes[nodeName] == node.UID && oldKey.rule == key.rule {
			return 0
		}

		if oldBatch.frozen() {
			return r.untilBatchWake(oldKey)
		}

		logger.V(2).Info("The Node was created again, or has another NewNode rule, so it leaves its batch",
			r.groupValues(oldKey)...)
		r.removeNodeFromBatch(ctx, oldKey, nodeName, oldBatch.nodes[nodeName] != node.UID)
	}

	if batch, ok := r.batches[key]; ok {
		if batch.closed() {
			return r.untilBatchWake(key)
		}

		batch.nodes[nodeName] = node.UID

		logger.V(2).Info("Added the Node to a batch of new nodes",
			append(r.groupValues(key), "batchSize", len(batch.nodes))...)

		if len(batch.nodes) == maxBatchNodes {
			batch.endTime = r.newBatchEndTime(0)
			logger.V(2).Info("The batch of new nodes is full, so it ends now", r.groupValues(key)...)
		}

		return 0
	}

	if r.batches == nil {
		r.batches = make(map[batchKey]*pendingBatch)
	}

	batch := &pendingBatch{nodes: map[string]types.UID{nodeName: node.UID}, endTime: r.newBatchEndTime(r.batchPeriod)}
	r.batches[key] = batch

	logger.V(2).Info("Started a batch of new nodes", append(r.groupValues(key), "batchEndTime", batch.endTime)...)

	return time.Until(batch.endTime)
}

// newBatchEndTime returns now plus period, plus the nanoseconds that make it differ from the end of each other batch.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.newBatchEndTime
func (r *Reconciler) newBatchEndTime(period time.Duration) time.Time {
	endTime := time.Now().Add(period)

	for r.batchEndTimeInUse(endTime) {
		endTime = endTime.Add(time.Nanosecond)
	}

	return endTime
}

// batchEndTimeInUse reports whether a batch ends at endTime, to the nanosecond.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.batchEndTimeInUse
func (r *Reconciler) batchEndTimeInUse(endTime time.Time) bool {
	for _, batch := range r.batches {
		if batch.endTime.UnixNano() == endTime.UnixNano() {
			return true
		}
	}

	return false
}

// pendingBatchOf returns the key of the pending batch that contains the node.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.pendingBatchOf
func (r *Reconciler) pendingBatchOf(nodeName string) (batchKey, bool) {
	for key, batch := range r.batches {
		if _, ok := batch.nodes[nodeName]; ok {
			return key, true
		}
	}

	return batchKey{}, false
}

// removeNodeFromPendingBatch removes the node from each pending batch that is not frozen.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.removeNodeFromPendingBatch
func (r *Reconciler) removeNodeFromPendingBatch(ctx context.Context, nodeName string, isDeleted bool) {
	for key, batch := range r.batches {
		if !batch.frozen() {
			r.removeNodeFromBatch(ctx, key, nodeName, isDeleted)
		}
	}
}

// removeNodeFromBatch removes the node from the batch of key, and drops a batch with no node.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.removeNodeFromBatch
func (r *Reconciler) removeNodeFromBatch(ctx context.Context, key batchKey, nodeName string, isDeleted bool) {
	batch, ok := r.batches[key]
	if !ok {
		return
	}

	if _, ok := batch.nodes[nodeName]; !ok {
		return
	}

	delete(batch.nodes, nodeName)

	if len(batch.nodes) == 0 {
		delete(r.batches, key)
	}

	logger := klog.FromContext(ctx).WithValues(r.groupValues(key)...)
	logger.V(2).Info("Removed the Node from a batch of new nodes", "node", nodeName, "deleted", isDeleted)
}

// batchKeyForNode returns the key of the batch of the node for its rule: the rule, and the value of its groupBy label.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.batchKeyForNode
func (r *Reconciler) batchKeyForNode(node *corev1.Node, rule lifecyclepolicy.Rule) batchKey {
	if len(rule.GroupBy) == 0 {
		return batchKey{rule: rule.Name}
	}

	value, ok := node.Labels[rule.GroupBy]
	if !ok {
		return batchKey{rule: rule.Name}
	}

	return batchKey{
		rule:    rule.Name,
		labeled: true,
		value:   value,
	}
}

// groupValues returns the values of the logs for the batch of key: its rule, and its group with a groupBy label.
// NVSentinel: lifecycle-manager/internal/controller/nodevalidation_controller.go: NodeValidationReconciler.groupAttr
func (r *Reconciler) groupValues(key batchKey) []any {
	values := []any{"rule", key.rule}

	label := r.rules[key.rule].GroupBy

	switch {
	case len(label) == 0:
		return values
	case !key.labeled:
		return append(values, "group", label+" (missing)")
	default:
		return append(values, "group", label+"="+key.value)
	}
}
