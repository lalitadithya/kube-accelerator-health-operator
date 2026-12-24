package mvcc

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	etcd3metrics "k8s.io/apiserver/pkg/storage/etcd3/metrics"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"
	"k8s.io/klog/v2"
)

// resultBuffer is the number of events that a watch holds for its client.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: outgoingBufSize
const resultBuffer = 100

// The messages of the refusals of a watch: the store serves only the watch of the reflector of the watch cache.
const (
	// selectorRefused is the message of a watch with a label or field selector.
	selectorRefused = "a watch of the storage cannot have a label or field selector"

	// initialEventsRefused is the message of a watch that asks for initial events.
	initialEventsRefused = "a watch of the storage sends no initial events"
)

// watcher sends the events of one watch to its client, in the order of their revisions.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan
type watcher struct {
	// store is the store of the watch.
	store *Store

	// key is the key of the watch, or its prefix for a recursive watch.
	key string

	// recursive tells that the watch sends the events of each key with the prefix key.
	recursive bool

	// ctx ends when the watch stops.
	ctx context.Context

	// cancel stops the watch.
	cancel context.CancelFunc

	// result is the channel of the events to the client.
	result chan watch.Event
}

// Watch implements storage.Interface for the reflector of the watch cache: each event after the resourceVersion.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watcher.Watch
func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	select {
	case <-ctx.Done():
		return watch.NewEmptyWatch(), nil
	default:
	}

	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare the key: %w", err)
	}

	revision, err := s.versioner.ParseResourceVersion(opts.ResourceVersion)
	if err != nil {
		return nil, err
	}

	if err := refused(revision, opts); err != nil {
		return nil, err
	}

	current, err := s.GetCurrentResourceVersion(ctx)
	if err != nil {
		return ended(ctx, fmt.Errorf("failed to start the watch: %w", err))
	}

	var startErr error
	if revision > current {
		startErr = storage.NewTooLargeResourceVersionError(revision, current, 1)
	}

	storeWatch := &watcher{
		store:     s,
		key:       preparedKey,
		recursive: opts.Recursive,
		result:    make(chan watch.Event, resultBuffer),
	}
	storeWatch.ctx, storeWatch.cancel = context.WithCancel(ctx)
	stopOnClose := context.AfterFunc(s.ctx, storeWatch.cancel)

	started := s.spawn(func() {
		defer stopOnClose()

		storeWatch.run(revisionOf(revision), startErr)
	})
	if !started {
		storeWatch.cancel()

		return nil, errors.New("the storage is closed")
	}

	utilflowcontrol.WatchInitialized(ctx)

	return storeWatch, nil
}

// refused returns BadRequest for a watch with a selector, or with initial events from sendInitialEvents or from 0.
func refused(revision uint64, opts storage.ListOptions) error {
	switch {
	case !opts.Predicate.Empty():
		return apierrors.NewBadRequest(selectorRefused)
	case opts.SendInitialEvents != nil || revision == 0:
		return apierrors.NewBadRequest(initialEventsRefused)
	default:
		return nil
	}
}

// ended returns the result of a watch whose start failed with err: an empty watch when ctx ended, else err.
func ended(ctx context.Context, err error) (watch.Interface, error) {
	select {
	case <-ctx.Done():
		return watch.NewEmptyWatch(), nil
	default:
		return nil, err
	}
}

// Stop implements watch.Interface.
func (w *watcher) Stop() {
	w.cancel()
}

// ResultChan implements watch.Interface.
func (w *watcher) ResultChan() <-chan watch.Event {
	return w.result
}

// run sends the writes after after: Expired at a gap or a driver error, InternalError at a bad value, none at a stop.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.startWatching
func (w *watcher) run(after int64, startErr error) {
	defer close(w.result)
	defer w.cancel()

	if startErr != nil {
		w.sendError(startErr)

		return
	}

	next := after + 1

	for event, err := range w.store.driver.Watch(w.ctx, after) {
		switch {
		case w.ctx.Err() != nil:
			return
		case err != nil:
			w.sendError(expired(err))

			return
		case event.Revision != next:
			gapErr := fmt.Errorf("the watch got the revision %d where the revision %d must be", event.Revision, next)
			w.sendError(expired(gapErr))

			return
		}

		next++

		w.remember(event)

		if !w.selects(event.Key) {
			continue
		}

		etcd3metrics.RecordEtcdEvent(w.store.groupResource)

		obj, err := w.decode(event.Value, event.Revision)
		if err != nil {
			etcd3metrics.RecordDecodeError(w.store.groupResource)
			w.sendError(err)

			return
		}

		if !w.send(watch.Event{Type: event.Type, Object: obj}) {
			return
		}
	}

	if w.ctx.Err() == nil {
		w.sendError(expired(errors.New("the watch of the driver ended")))
	}
}

// remember keeps the version of the key of an event, so that a write with that version needs no read of the driver.
func (w *watcher) remember(event Event) {
	if event.Type == watch.Deleted {
		w.store.versions.forget(event.Key, event.Revision)

		return
	}

	w.store.versions.record(event.Key, event.Revision, event.CreateRevision)
}

// selects reports whether the watch sends the events of key.
func (w *watcher) selects(key string) bool {
	return key == w.key || (w.recursive && strings.HasPrefix(key, w.key))
}

// decode returns the object of data, with revision as its resourceVersion.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: decodeObj
func (w *watcher) decode(data []byte, revision int64) (runtime.Object, error) {
	obj, err := runtime.Decode(w.store.codec, data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the value of the revision %d: %w", revision, err)
	}

	if err := w.store.versioner.UpdateObject(obj, resourceVersion(revision)); err != nil {
		return nil, fmt.Errorf("failed to set the resourceVersion %d of the object: %w", revision, err)
	}

	return obj, nil
}

// send sends an event to the client, and reports whether the watch still runs.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.sendEvent
func (w *watcher) send(event watch.Event) bool {
	select {
	case w.result <- event:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// sendError sends err to the client as an ERROR event with its status, unless the watch stopped.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.sendError
func (w *watcher) sendError(err error) {
	if errors.Is(err, context.Canceled) || w.ctx.Err() != nil {
		return
	}

	klog.V(4).InfoS("The watch of the storage ended with an error", "resource", w.store.groupResource, "err", err)

	status := errorStatus(err)
	w.send(watch.Event{Type: watch.Error, Object: &status})
}

// expired returns the error Expired (410) for an error of the driver, so that the watch cache lists again.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go: interpretWatchError
func expired(err error) error {
	if errors.Is(err, ErrTooOld) {
		return apierrors.NewResourceExpired(watchTooOld)
	}

	return apierrors.NewResourceExpired(fmt.Sprintf("the watch of the storage ended: %v", err))
}

// errorStatus returns the status of the ERROR event of err. Another error with no status is an internal error.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: transformErrorToEvent
func errorStatus(err error) metav1.Status {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		status = apierrors.NewInternalError(err)
	}

	return status.Status()
}
