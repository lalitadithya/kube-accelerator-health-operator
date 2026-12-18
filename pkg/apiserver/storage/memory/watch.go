package memory

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	utilflowcontrol "k8s.io/apiserver/pkg/util/flowcontrol"
)

// resultBuffer is the number of events that a watch holds for its client, as in etcd3 of k8s.io/apiserver.
const resultBuffer = 100

// watcher sends the events of one watch to its client. It reads the history of the store, so a slow client never
// blocks a write. A client that falls behind the history gets the error Expired, and lists again.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan
type watcher struct {
	store     *Store
	key       string
	recursive bool
	pred      storage.SelectionPredicate
	ctx       context.Context
	cancel    context.CancelFunc
	result    chan watch.Event
}

// Watch implements storage.Interface, with the semantics of etcd3:
//
//   - With no resourceVersion or 0, and no sendInitialEvents, the watch is a legacy watch. It starts with an ADDED
//     event for each current object.
//   - With sendInitialEvents, the watch starts with the current objects too. With allowWatchBookmarks, a bookmark
//     with the annotation k8s.io/initial-events-end then tells their end.
//   - Else the watch sends the events after the resourceVersion, or after the current revision for 0.
//
// An error comes as an ERROR event: Expired for a resourceVersion before the history, and TooLargeResourceVersion for
// a resourceVersion after the current revision.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watcher.Watch
func (s *Store) Watch(ctx context.Context, key string, opts storage.ListOptions) (watch.Interface, error) {
	key, err := storage.PrepareKey(s.resourcePrefix, key, opts.Recursive)
	if err != nil {
		return nil, err
	}

	revision, err := s.versioner.ParseResourceVersion(opts.ResourceVersion)
	if err != nil {
		return nil, err
	}

	w := &watcher{store: s, key: key, recursive: opts.Recursive, pred: opts.Predicate,
		result: make(chan watch.Event, resultBuffer)}
	if w.pred.Empty() {
		w.pred = storage.Everything
	}

	w.ctx, w.cancel = context.WithCancel(ctx)

	// The start comes from the store now, so the watch gets each write after the return.
	var (
		initial    []*object
		start      = revision
		startErr   error
		current, _ = s.GetCurrentResourceVersion(ctx)
	)

	switch {
	case revision > current:
		// The resourceVersion can come from the store before a restart: the revision of a new store starts at 1. The
		// error makes the client list again, as the watch cache does.
		// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/watch_cache.go: watchCache.waitUntilFreshLocked
		startErr = storage.NewTooLargeResourceVersionError(revision, current, 1)
	case initialEventsRequired(revision, opts):
		initial, start, startErr = s.list(key, opts.Recursive, "", 0, "")
	case revision == 0:
		start = current
	}

	go w.run(initial, start, startErr, initialEventsEndBookmarkRequired(opts))

	// The store cannot tell when the watch has caught up, so it tells priority and fairness at once, as etcd3 does.
	utilflowcontrol.WatchInitialized(ctx)

	return w, nil
}

// initialEventsRequired reports whether the watch starts with the current objects.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: areInitialEventsRequired
func initialEventsRequired(revision uint64, opts storage.ListOptions) bool {
	if opts.SendInitialEvents == nil && revision == 0 {
		return true
	}

	if !utilfeature.DefaultFeatureGate.Enabled(features.WatchList) {
		return false
	}

	return opts.SendInitialEvents != nil && *opts.SendInitialEvents
}

// initialEventsEndBookmarkRequired reports whether a bookmark tells the end of the current objects.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: isInitialEventsEndBookmarkRequired
func initialEventsEndBookmarkRequired(opts storage.ListOptions) bool {
	if !utilfeature.DefaultFeatureGate.Enabled(features.WatchList) {
		return false
	}

	return opts.SendInitialEvents != nil && *opts.SendInitialEvents && opts.Predicate.AllowWatchBookmarks
}

// Stop implements watch.Interface.
func (w *watcher) Stop() {
	w.cancel()
}

// ResultChan implements watch.Interface.
func (w *watcher) ResultChan() <-chan watch.Event {
	return w.result
}

// run sends the initial objects, and then the events after the revision start, until the watch stops. It closes the
// result channel at the end.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.startWatching
func (w *watcher) run(initial []*object, start uint64, startErr error, bookmark bool) {
	defer close(w.result)

	if startErr != nil {
		w.sendError(startErr)

		return
	}

	if !w.sendInitial(initial, start, bookmark) {
		return
	}

	for revision := start; ; {
		events, changed, err := w.store.since(revision)
		if err != nil {
			w.sendError(err)

			return
		}

		var ok bool
		if revision, ok = w.sendEvents(events, revision); !ok {
			return
		}

		select {
		case <-changed:
		case <-w.ctx.Done():
			return
		}
	}
}

// sendInitial sends the initial objects that the predicate selects as ADDED events. With bookmark, it then sends the
// bookmark of their end. It reports whether the watch still runs.
func (w *watcher) sendInitial(initial []*object, start uint64, bookmark bool) bool {
	for _, stored := range initial {
		obj, err := w.decode(stored.data, stored.revision)
		if err != nil {
			w.sendError(err)

			return false
		}

		if w.filter(obj) && !w.send(watch.Event{Type: watch.Added, Object: obj}) {
			return false
		}
	}

	return !bookmark || w.sendBookmark(start)
}

// sendEvents sends the events of the key of the watch, and returns the revision of the last event. It reports whether
// the watch still runs.
func (w *watcher) sendEvents(events []event, revision uint64) (uint64, bool) {
	for _, e := range events {
		revision = e.revision

		if e.key != w.key && (!w.recursive || !strings.HasPrefix(e.key, w.key)) {
			continue
		}

		result, ok, err := w.transform(e)
		if err != nil {
			w.sendError(err)

			return revision, false
		}

		if ok && !w.send(result) {
			return revision, false
		}
	}

	return revision, true
}

// transform returns the event of the watch for a write, and whether the watch sends it. A modified object that the
// predicate selects now and not before is ADDED, and one that it selected before and not now is DELETED.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.transform
func (w *watcher) transform(e event) (watch.Event, bool, error) {
	current, previous, err := w.objects(e)
	if err != nil {
		return watch.Event{}, false, err
	}

	switch {
	case current == nil:
		return watch.Event{Type: watch.Deleted, Object: previous}, w.filter(previous), nil
	case e.previous == nil:
		return watch.Event{Type: watch.Added, Object: current}, w.filter(current), nil
	case w.pred.Empty():
		return watch.Event{Type: watch.Modified, Object: current}, true, nil
	}

	currentPasses, previousPasses := w.filter(current), w.filter(previous)

	switch {
	case currentPasses && previousPasses:
		return watch.Event{Type: watch.Modified, Object: current}, true, nil
	case currentPasses:
		return watch.Event{Type: watch.Added, Object: current}, true, nil
	default:
		return watch.Event{Type: watch.Deleted, Object: previous}, previousPasses, nil
	}
}

// objects returns the decoded objects of a write: the object after the write, nil for a delete, and the object before
// the write when the watch needs it. A delete sends the object before the write, with the revision of the delete. A
// predicate needs the object before the write to tell whether it selected it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.prepareObjs
func (w *watcher) objects(e event) (current, previous runtime.Object, err error) {
	if e.current != nil {
		if current, err = w.decode(e.current.data, e.revision); err != nil {
			return nil, nil, err
		}
	}

	if e.previous != nil && (e.current == nil || !w.pred.Empty()) {
		if previous, err = w.decode(e.previous.data, e.revision); err != nil {
			return nil, nil, err
		}
	}

	return current, previous, nil
}

// filter reports whether the predicate of the watch selects obj.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.filter
func (w *watcher) filter(obj runtime.Object) bool {
	matched, err := w.pred.Matches(obj)

	return err == nil && matched
}

// decode returns a new object of data, with revision as its resourceVersion.
func (w *watcher) decode(data []byte, revision uint64) (runtime.Object, error) {
	obj := w.store.newFunc()

	return obj, w.store.decode(data, revision, obj)
}

// sendBookmark sends the bookmark of the end of the initial objects: an empty object with the revision of the start,
// and the annotation k8s.io/initial-events-end. It reports whether the watch still runs.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.transform
func (w *watcher) sendBookmark(revision uint64) bool {
	obj := w.store.newFunc()

	err := w.store.versioner.UpdateObject(obj, revision)
	if err == nil {
		err = storage.AnnotateInitialEventsEndBookmark(obj)
	}

	if err != nil {
		w.sendError(err)

		return false
	}

	return w.send(watch.Event{Type: watch.Bookmark, Object: obj})
}

// send sends event to the client, and reports whether the watch still runs.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.sendEvent
func (w *watcher) send(event watch.Event) bool {
	select {
	case w.result <- event:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// sendError sends err to the client as an ERROR event with its status. Another error is an internal error.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: watchChan.sendError
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: transformErrorToEvent
func (w *watcher) sendError(err error) {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		status = apierrors.NewInternalError(err)
	}

	errStatus := status.Status()
	w.send(watch.Event{Type: watch.Error, Object: &errStatus})
}

// since returns the events after revision, and a channel that closes at the next write. The error is Expired when
// the history dropped an event after revision.
func (s *Store) since(revision uint64) ([]event, <-chan struct{}, error) {
	s.lock.RLock()
	defer s.lock.RUnlock()

	if revision < s.compacted {
		return nil, nil, apierrors.NewResourceExpired(watchTooOld)
	}

	i := sort.Search(len(s.history), func(i int) bool { return s.history[i].revision > revision })

	return slices.Clone(s.history[i:]), s.changed, nil
}
