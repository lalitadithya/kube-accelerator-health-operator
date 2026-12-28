package grouplock

import (
	"context"
	"crypto/rand"
	"fmt"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
	"k8s.io/component-base/metrics"
	"k8s.io/klog/v2"
)

// queuePoll is the timeout of the wait of a waiter for its wake-up in Valkey, after which it tries again.
const queuePoll = 50 * time.Millisecond

// valkeyTick is the step in which Valkey ends a blocked command at its timeout: 1/hz, with the default hz of 10.
const valkeyTick = 100 * time.Millisecond

// wakeTimeout is the longest wait of a client for the end of the wait of a wake-up.
const wakeTimeout = queuePoll + valkeyTick + commandTimeout

// staleTime is the time with no try after which the first waiter leaves the queue: twice the gap of a live waiter.
const staleTime = 2 * wakeTimeout

// Lock is the lock of the groups of one resource in all apiservers.
type Lock struct {
	// client takes the lock in Valkey.
	client *Client

	// resource is the resource of the groups, in the logs and the metrics.
	resource string

	// key is the key of the lock: its value is the token of the holder.
	key string

	// queueKey is the sorted set of the waiters, by the order of their first try.
	queueKey string

	// seenKey is the hash of the time of the last try of each waiter, in milliseconds.
	seenKey string

	// ticketsKey is the counter that gives the order of the waiters.
	ticketsKey string

	// wakePrefix starts the key of the list that wakes a waiter.
	wakePrefix string

	// waitDuration observes the wait of each group for the lock.
	waitDuration metrics.ObserverMetric

	// holdDuration observes the time of each hold, from the take to the release.
	holdDuration metrics.ObserverMetric

	// fallbacks counts the groups with no lock, because Valkey did not answer.
	fallbacks metrics.CounterMetric

	// releaseFailures counts the releases that Valkey did not answer.
	releaseFailures metrics.CounterMetric

	// expired counts the releases that found the lock of another holder, or no lock: the TTL ended the hold.
	expired metrics.CounterMetric
}

// Hold is one hold of a lock, from its take to its release.
type Hold struct {
	// lock is the lock of the hold.
	lock *Lock

	// token is the value of the key of the lock while the hold has it.
	token string

	// acquired is the time of the take.
	acquired time.Time
}

// Acquire waits in the queue until it has the lock, or until ctx ends or its deadline passes. An error gives no hold.
func (l *Lock) Acquire(ctx context.Context) (*Hold, error) {
	skipping := time.Now().UnixNano() < l.client.skipUntil.Load()
	if skipping {
		l.fallbacks.Inc()

		return nil, nil
	}

	started := time.Now()
	token := rand.Text()

	err := l.waitInQueue(ctx, token)

	deadline, hasDeadline := ctx.Deadline()
	deadlinePassed := hasDeadline && !time.Now().Before(deadline)
	ctxEnded := ctx.Err() != nil || deadlinePassed

	switch {
	case err == nil:
		l.waitDuration.Observe(time.Since(started).Seconds())

		hold := &Hold{
			lock:     l,
			token:    token,
			acquired: time.Now(),
		}

		return hold, nil
	case ctxEnded:
		l.leave(ctx, token)

		timerBehind := ctx.Err() == nil
		if timerBehind {
			err = fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
		}

		return nil, fmt.Errorf("failed to take the lock of %s before the deadline of the group: %w", l.resource, err)
	default:
		l.client.skip()
		l.fallbacks.Inc()
		klog.ErrorS(err, "Failed to take the lock of a group in Valkey: the groups commit with no lock for a while",
			"resource", l.resource,
			"skip", skipTime)

		return nil, nil
	}
}

// waitInQueue enters the queue of the lock, and tries again at each wake-up, until it has the lock or an error.
func (l *Lock) waitInQueue(ctx context.Context, token string) error {
	for {
		acquired, err := l.tryInQueue(ctx, token)
		if err != nil {
			return fmt.Errorf("failed to try the lock in its queue: %w", err)
		}

		if acquired {
			return nil
		}

		if err := l.waitWake(ctx, token); err != nil {
			return fmt.Errorf("failed to wait for the wake-up of the lock: %w", err)
		}
	}
}

// tryInQueue adds token to the queue, and takes the lock when token is first and the lock is free.
func (l *Lock) tryInQueue(ctx context.Context, token string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()

	keys := []string{
		l.key,
		l.queueKey,
		l.seenKey,
		l.ticketsKey,
		l.wakePrefix + token,
	}
	args := []string{
		token,
		strconv.FormatInt(l.client.ttl.Milliseconds(), 10),
		strconv.FormatInt(staleTime.Milliseconds(), 10),
	}

	acquired, err := queueScript.Exec(ctx, l.client.valkey, keys, args).AsInt64()
	if err != nil {
		return false, fmt.Errorf("failed to run the script of the queue: %w", err)
	}

	return acquired == 1, nil
}

// waitWake waits for the wake-up of token, at most queuePoll in Valkey.
func (l *Lock) waitWake(ctx context.Context, token string) error {
	ctx, cancel := context.WithTimeout(ctx, wakeTimeout)
	defer cancel()

	popWake := l.client.valkey.B().
		Blpop().
		Key(l.wakePrefix + token).
		Timeout(queuePoll.Seconds()).
		Build().
		ToRetryable()

	err := l.client.valkey.Do(ctx, popWake).Error()
	if err != nil && !valkey.IsValkeyNil(err) {
		return fmt.Errorf("failed to pop the wake-up: %w", err)
	}

	return nil
}

// leave removes token from the queue, and wakes the next waiter if the lock is free. A failure only shows in a log.
func (l *Lock) leave(ctx context.Context, token string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()

	keys := []string{
		l.key,
		l.queueKey,
		l.seenKey,
		l.wakePrefix + token,
	}
	args := []string{
		token,
		l.wakePrefix,
		strconv.FormatInt(l.client.ttl.Milliseconds(), 10),
	}

	if err := leaveScript.Exec(ctx, l.client.valkey, keys, args).Error(); err != nil {
		l.client.skip()
		klog.V(2).InfoS("Failed to leave the queue of a lock in Valkey", "resource", l.resource, "err", err)
	}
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

	switch {
	case err != nil:
		lock.client.skip()
		lock.releaseFailures.Inc()
		klog.ErrorS(err, "Failed to release the lock of a group in Valkey: Valkey frees it at its TTL",
			"resource", lock.resource)
	case released == 0:
		lock.expired.Inc()
		klog.V(2).InfoS("The lock of a group expired before its release: another group could start in the hold",
			"resource", lock.resource,
			"hold", time.Since(h.acquired))
	}
}
