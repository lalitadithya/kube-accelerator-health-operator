package lock

import (
	"context"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// wakeSource is the source of the unlock wakes of a controller: it keeps the workqueue of the controller.
type wakeSource struct {
	// controller is the name of the controller.
	controller string
}

// Start keeps queue for the unlock wakes of the controller, in place of the workqueue of an earlier start.
func (s wakeSource) Start(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	wakeQueues.Store(s.controller, queue)

	return nil
}
