package mvcc

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	etcd3metrics "k8s.io/apiserver/pkg/storage/etcd3/metrics"
	"k8s.io/klog/v2"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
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

	// predicate selects the objects of the events that the watch sends.
	predicate storage.SelectionPredicate

	// ctx ends when the watch stops.
	ctx context.Context

	// cancel stops the watch.
	cancel context.CancelFunc

	// result is the channel of the events to the client.
	result chan watch.Event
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
		if w.ctx.Err() != nil {
			return
		}

		if err != nil {
			w.sendError(expired(err))

			return
		}

		if event.Revision != next {
			gapErr := fmt.Errorf("the watch got the revision %d where the revision %d must be", event.Revision, next)
			w.sendError(expired(gapErr))

			return
		}

		next++

		if !w.sendSelected(event) {
			return
		}
	}

	if w.ctx.Err() == nil {
		w.sendError(expired(fmt.Errorf("the watch of the driver ended: %w", sharederrors.ErrUnavailable)))
	}
}

// sendSelected sends the event of a write when the watch selects its key and object, and reports whether it still runs.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.transform
func (w *watcher) sendSelected(event Event) bool {
	if !w.selects(event.Key) {
		return true
	}

	updateWithSelector := event.Type == watch.Modified && !w.predicate.Empty()
	if updateWithSelector {
		w.sendError(apierrors.NewResourceExpired(selectedUpdate))

		return false
	}

	etcd3metrics.RecordEtcdEvent(w.store.groupResource)

	obj, err := w.decode(event.Value, event.Revision)
	if err != nil {
		etcd3metrics.RecordDecodeError(w.store.groupResource)
		w.sendError(err)

		return false
	}

	if !w.matches(obj) {
		return true
	}

	return w.send(watch.Event{Type: event.Type, Object: obj})
}

// matches reports whether the predicate of the watch selects obj. An error of the predicate selects nothing.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.filter
func (w *watcher) matches(obj runtime.Object) bool {
	if w.predicate.Empty() {
		return true
	}

	matched, err := w.predicate.Matches(obj)

	return err == nil && matched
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
