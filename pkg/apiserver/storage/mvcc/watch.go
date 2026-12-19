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

// resultBuffer is the number of events that a watch holds for its client, as in etcd3 of k8s.io/apiserver.
const resultBuffer = 100

// The messages of the refusals of a watch: the store serves only the watch of the reflector of the watch cache.
const (
	selectorRefused      = "a watch of the storage cannot have a label or field selector: the watch cache filters"
	initialEventsRefused = "a watch of the storage sends no initial events: list, then watch from the " +
		"resourceVersion of the list"
)

// watcher sends the events of one watch to its client, in the order of their revisions. The Watcher of the store
// pushes the writes to it. It ends with Expired at each error of the driver, and at a gap in the revisions. It ends
// with an ERROR event of its own when an object does not decode.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan
type watcher struct {
	store     *Store
	key       string
	recursive bool

	ctx    context.Context
	cancel context.CancelFunc
	result chan watch.Event
}

// Watch implements storage.Interface for the reflector of the watch cache: it sends each event after the
// resourceVersion, in order. A DELETED event has the last state of the object, with the revision of the delete. The
// watch refuses a label or field selector, and initial events: the cache serves them to the clients. It sends no
// bookmark. A resourceVersion after the current revision gets TooLargeResourceVersion. Each error of the driver ends
// the watch with Expired, so the cache lists again.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watcher.Watch
func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	// A watch with an ended context closes at once, as a watch of etcd3 does.
	select {
	case <-ctx.Done():
		return watch.NewEmptyWatch(), nil
	default:
	}

	preparedKey, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return nil, err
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
		return ended(ctx, err)
	}

	var startErr error
	if revision > current {
		startErr = storage.NewTooLargeResourceVersionError(revision, current, 1)
	}

	w := &watcher{store: s, key: preparedKey, recursive: opts.Recursive, result: make(chan watch.Event, resultBuffer)}
	w.ctx, w.cancel = context.WithCancel(ctx)
	stopOnClose := context.AfterFunc(s.ctx, w.cancel)

	if !s.spawn(func() {
		defer stopOnClose()

		w.run(revisionOf(revision), startErr)
	}) {
		w.cancel()

		return nil, errors.New("the storage is closed")
	}

	// The store cannot tell when the watch has caught up, so it tells priority and fairness at once, as etcd3 does.
	utilflowcontrol.WatchInitialized(ctx)

	return w, nil
}

// refused returns the error BadRequest for a watch that the store does not serve. That is a watch with a selector,
// or a watch that asks for initial events with sendInitialEvents or the resourceVersion 0.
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

// ended returns the result of a watch whose start failed with err. When the context of the watch ended, the watch is
// not an error. It closes at once, as a watch of etcd3 with an ended context does. A driver that reads a database can
// fail with the error of the context.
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

// run sends the writes after the revision after until the watch stops or fails. The revisions must come one after
// the other: a gap tells that the watch lost a write, so the watch ends with Expired. The watch never ends with no
// error while it runs, so the reflector of the watch cache always lists again. run closes the result channel at the
// end.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.startWatching
func (w *watcher) run(after int64, startErr error) {
	defer close(w.result)
	defer w.cancel()

	if startErr != nil {
		w.sendError(startErr)

		return
	}

	next := after + 1

	for e, err := range w.store.driver.Watch(w.ctx, after) {
		switch {
		case w.ctx.Err() != nil:
			return
		case err != nil:
			w.sendError(expired(err))

			return
		case e.Revision != next:
			w.sendError(expired(fmt.Errorf("the watch got the revision %d where the revision %d must be",
				e.Revision, next)))

			return
		}

		next++

		w.remember(e)

		if !w.selects(e.Key) {
			continue
		}

		// The events received metric of k8s.io/apiserver, as the etcd3 watcher records it.
		etcd3metrics.RecordEtcdEvent(w.store.groupResource)

		obj, err := w.decode(e.Value, e.Revision)
		if err != nil {
			etcd3metrics.RecordDecodeError(w.store.groupResource)
			w.sendError(err)

			return
		}

		if !w.send(watch.Event{Type: e.Type, Object: obj}) {
			return
		}
	}

	if w.ctx.Err() == nil {
		w.sendError(expired(errors.New("the watch of the driver ended")))
	}
}

// remember keeps the version of the key of an event. Then a write with a suggestion of that version needs no read of
// the driver.
func (w *watcher) remember(e Event) {
	if e.Type == watch.Deleted {
		w.store.versions.forget(e.Key, e.Revision)

		return
	}

	w.store.versions.record(e.Key, e.Revision, e.CreateRevision)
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
		return nil, err
	}

	if err := w.store.versioner.UpdateObject(obj, resourceVersion(revision)); err != nil {
		return nil, fmt.Errorf("failure to version api object (%d) %#v: %w", revision, obj, err)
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

// expired returns the error Expired (410) for an error of the driver, so that the reflector of the watch cache lists
// again.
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
