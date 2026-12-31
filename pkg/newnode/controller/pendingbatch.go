package controller

import (
	"time"

	"k8s.io/apimachinery/pkg/types"
)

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
