package grouplock

import (
	"context"
	"strconv"
	"time"

	"k8s.io/klog/v2"
)

// Hold is one hold of a lock, from its take to its release.
type Hold struct {
	// lock is the lock of the hold.
	lock *Lock

	// token is the value of the key of the lock while the hold has it.
	token string

	// acquired is the time of the take.
	acquired time.Time
}

// Release frees the lock if the hold has it, and wakes the next waiter. After a failure, Valkey frees it at its TTL.
func (h *Hold) Release(ctx context.Context) {
	lock := h.lock
	lock.holdDuration.Observe(time.Since(h.acquired).Seconds())

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()

	keys := []string{
		lock.key,
		lock.queueKey,
	}
	args := []string{
		h.token,
		lock.wakePrefix,
		strconv.FormatInt(lock.client.ttl.Milliseconds(), 10),
	}

	released, err := releaseScript.Exec(ctx, lock.client.valkey, keys, args).AsInt64()
	if err != nil {
		lock.client.skip()
		lock.releaseFailures.Inc()
		klog.ErrorS(err, "Failed to release the lock of a group in Valkey: Valkey frees it at its TTL",
			"resource", lock.resource)

		return
	}

	if released == 0 {
		lock.expired.Inc()
		klog.V(2).InfoS("The lock of a group expired before its release: another group could start in the hold",
			"resource", lock.resource,
			"hold", time.Since(h.acquired))
	}
}
