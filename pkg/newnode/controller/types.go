package controller

import (
	"time"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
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

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "NewNodeReconcileFailed"

// validationRequestPrefix starts the name of the ValidationRequest of a batch, before its end time in nanoseconds.
const validationRequestPrefix = "newnode-"

// BatchSpanName is the name of the span of the end of a batch: the root of the trace of its ValidationRequest.
const BatchSpanName = sharedtypes.NewNodeController + ".batch"

// tracerName is the name of the tracer of the ends of the batches.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/newnode/controller"
