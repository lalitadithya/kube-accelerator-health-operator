package groupcommit

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/metrics"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The default caps of a group.
const (
	// DefaultMaxWrites is the default of Options.MaxWrites.
	DefaultMaxWrites = 256

	// DefaultMaxBytes is the default of Options.MaxBytes: the largest value that the API accepts.
	DefaultMaxBytes = mvcc.MaxValueSize
)

// ErrStopping is a 503 that a driver returns with no wrap: the committer stops, and did not send the write.
var ErrStopping error = &apierrors.StatusError{
	ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    http.StatusServiceUnavailable,
		Reason:  metav1.StatusReasonServiceUnavailable,
		Message: "the apiserver stops, and did not send the write to the database",
		Details: &metav1.StatusDetails{RetryAfterSeconds: 1},
	},
}

// Options are the settings of the committers of a process.
type Options struct {
	// MaxWrites is the most writes of a group.
	MaxWrites int

	// MaxBytes is the most bytes of the values of a group. A group always takes its first write.
	MaxBytes int

	// Timeout is the longest time of a write: its wait in the queue and the commit of its group.
	Timeout time.Duration

	// Shutdown closes at the start of the shutdown of the process, or is nil.
	Shutdown <-chan struct{}

	// ShutdownDelay is the time after the start of the shutdown in which the committer still commits.
	ShutdownDelay time.Duration
}

// Writer is the part of a driver that writes a group in one transaction.
type Writer interface {
	// WriteGroup commits the writes of the group that pass Check, and returns the first revision, or 0 for no write.
	WriteGroup(ctx context.Context, group *Group) (int64, error)
}

// Committer queues the writes of one resource of a process, and commits them in groups, one group at a time.
type Committer struct {
	// writer writes each group.
	writer Writer

	// resource is the resource of the writes, in the logs.
	resource string

	// options are the caps of a group and the timeout of a write.
	options Options

	// mu guards queue and stopped, and the close of wake.
	mu sync.Mutex

	// queue holds the writes that wait for a group, in their order.
	queue []*Write

	// stopped tells that the committer takes no more writes.
	stopped bool

	// wake holds one signal when the queue has a new write, and closes at the stop.
	wake chan struct{}

	// ended closes when the loop of the groups ends, after the stop.
	ended chan struct{}

	// queueWait observes the wait of each write in the queue.
	queueWait metrics.ObserverMetric

	// groupWrites observes the number of the writes of each group.
	groupWrites metrics.ObserverMetric

	// groups counts the groups.
	groups metrics.CounterMetric

	// failedGroups counts the groups that failed.
	failedGroups metrics.CounterMetric
}

// New returns the committer of the resource, which writes its groups with writer until Close.
func New(resource string, writer Writer, options Options) *Committer {
	RegisterMetrics()

	committer := &Committer{
		writer:       writer,
		resource:     resource,
		options:      options,
		wake:         make(chan struct{}, 1),
		ended:        make(chan struct{}),
		queueWait:    queueWait.WithLabelValues(resource),
		groupWrites:  groupWrites.WithLabelValues(resource),
		groups:       groups.WithLabelValues(resource),
		failedGroups: failedGroups.WithLabelValues(resource),
	}

	go committer.run()
	go committer.stopAfterDelay()

	return committer
}

// Write queues a write of value at key, or a delete for nil, and returns its revision after the commit of its group.
func (c *Committer) Write(ctx context.Context, key string, value []byte, expected int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, c.options.Timeout)
	defer cancel()

	write := &Write{
		Key:      key,
		Value:    value,
		Expected: expected,
		ctx:      ctx,
		queued:   time.Now(),
		answer:   make(chan result, 1),
	}

	if !c.enqueue(write) {
		return 0, ErrStopping
	}

	select {
	case answer := <-write.answer:
		return answer.revision, answer.err
	case <-ctx.Done():
	}

	select {
	case answer := <-write.answer:
		return answer.revision, answer.err
	default:
		return 0, fmt.Errorf("failed to wait for the commit of the write of %s: %w", key, ctx.Err())
	}
}

// Ended reports whether ctx ended, also when its deadline passed before its timer ended it, as on a busy host.
func Ended(ctx context.Context) bool {
	deadline, hasDeadline := ctx.Deadline()
	deadlinePassed := hasDeadline && !time.Now().Before(deadline)

	return ctx.Err() != nil || deadlinePassed
}

// Close stops the committer: each queued write gets ErrStopping. It returns after the end of the group in flight.
func (c *Committer) Close() {
	c.stop()
	<-c.ended
}

// enqueue adds the write to the queue, and reports false when the committer stopped.
func (c *Committer) enqueue(write *Write) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.stopped {
		return false
	}

	c.queue = append(c.queue, write)

	select {
	case c.wake <- struct{}{}:
	default:
	}

	return true
}

// run commits the queued writes in groups, one group at a time, until the stop.
func (c *Committer) run() {
	defer close(c.ended)

	for range c.wake {
		for group := c.take(); group != nil; group = c.take() {
			c.commit(group)
		}
	}
}

// take removes the next group from the queue: the live writes in order, up to the caps, or nil for no live write.
func (c *Committer) take() *Group {
	c.mu.Lock()
	defer c.mu.Unlock()

	group := &Group{}
	size := 0
	now := time.Now()

	for len(c.queue) > 0 {
		write := c.queue[0]

		writesFull := len(group.writes) == c.options.MaxWrites
		bytesFull := len(group.writes) > 0 && size+len(write.Value) > c.options.MaxBytes

		if writesFull || bytesFull {
			break
		}

		c.queue[0] = nil
		c.queue = c.queue[1:]

		if Ended(write.ctx) {
			continue
		}

		c.queueWait.Observe(now.Sub(write.queued).Seconds())

		size += len(write.Value)
		group.add(write)
	}

	if len(c.queue) == 0 {
		c.queue = nil
	}

	if len(group.writes) == 0 {
		return nil
	}

	return group
}

// commit writes the group within its deadline, with the span of its first write, and answers its writes.
func (c *Committer) commit(group *Group) {
	spanContext := trace.ContextWithSpan(context.Background(), trace.SpanFromContext(group.writes[0].ctx))

	ctx, cancel := context.WithDeadline(spanContext, group.deadline)
	defer cancel()

	c.groups.Inc()
	c.groupWrites.Observe(float64(len(group.writes)))

	first, err := c.writer.WriteGroup(ctx, group)
	if err != nil {
		c.failedGroups.Inc()
		klog.V(2).InfoS(
			"Failed to commit a group of writes",
			"resource", c.resource,
			"writes", len(group.writes),
			"err", err,
		)
		group.fail(err)

		return
	}

	group.commit(first)
}

// stop refuses the queued writes and each new write with ErrStopping, and ends the loop after the group in flight.
func (c *Committer) stop() {
	c.mu.Lock()

	if c.stopped {
		c.mu.Unlock()

		return
	}

	queued := c.queue
	c.queue = nil
	c.stopped = true
	close(c.wake)
	c.mu.Unlock()

	for _, write := range queued {
		write.reply(0, ErrStopping)
	}
}

// stopAfterDelay stops the committer at the end of the shutdown delay, or returns when the loop ends first.
func (c *Committer) stopAfterDelay() {
	select {
	case <-c.options.Shutdown:
	case <-c.ended:
		return
	}

	klog.V(2).InfoS(
		"The process stops: the writes commit until the end of the shutdown delay",
		"resource", c.resource,
		"delay", c.options.ShutdownDelay,
	)

	delay := time.NewTimer(c.options.ShutdownDelay)
	defer delay.Stop()

	select {
	case <-delay.C:
		c.stop()
	case <-c.ended:
	}
}
