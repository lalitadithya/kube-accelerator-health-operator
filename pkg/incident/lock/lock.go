package lock

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RequeueDelay is the longest wait of a refused pass, for a wake that a full channel dropped.
const RequeueDelay = 500 * time.Millisecond

// wakeBuffer is the number of wakes that the channel of a controller holds.
const wakeBuffer = 1024

// wakeEvent is a wake of a controller for an Incident.
type wakeEvent = event.TypedGenericEvent[*incidentv1alpha1.Incident]

// locks holds the mutex, the resourceVersion of the last recorded write and the waiters of each Incident, by name.
type locks struct {
	// mutexes maps the name of each Incident to its *sync.Mutex.
	mutexes sync.Map
	// versions maps the name of each Incident to the resourceVersion of its last recorded write.
	versions sync.Map
	// unlockWaiters maps the name of each Incident to the *waitList of the controllers that wait for its unlock.
	unlockWaiters sync.Map
	// cacheWaiters maps the name of each Incident to the *waitList of the controllers that wait for its last write.
	cacheWaiters sync.Map
}

// waitList holds the controllers whose passes the lock of an Incident refused, until a wake.
type waitList struct {
	// mu locks controllers.
	mu sync.Mutex
	// controllers are the names of the controllers, once each.
	controllers []string
}

var (
	// incidents are the locks of the process.
	incidents locks
	// wakeChannels maps the name of each controller to the channel of its source of wakes.
	wakeChannels sync.Map
	// incidentCache is the cache of WakeOnCache, or nil: then no event of a cache wakes the waiters for a write.
	incidentCache atomic.Pointer[ctrlcache.Cache]
)

// Wakes returns the source of the wakes of controller, and replaces the channel of an earlier source of controller.
func Wakes(controller string) source.Source {
	wakes := make(chan wakeEvent, wakeBuffer)
	wakeChannels.Store(controller, wakes)

	return source.Channel(wakes, &handler.TypedEnqueueRequestForObject[*incidentv1alpha1.Incident]{})
}

// WakeOnCache wakes each waiter for the last write of an Incident when the Incident informer of cache gets the write.
func WakeOnCache(ctx context.Context, cache ctrlcache.Cache) error {
	informer, err := cache.GetInformer(ctx, &incidentv1alpha1.Incident{})
	if err != nil {
		return fmt.Errorf("failed to get the informer of the Incidents: %w", err)
	}

	_, err = informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    cacheGot,
		UpdateFunc: func(_, obj any) { cacheGot(obj) },
	})
	if err != nil {
		return fmt.Errorf("failed to add the handler of the wakes to the informer of the Incidents: %w", err)
	}

	incidentCache.Store(&cache)

	return nil
}

// TryLock locks the mutex of the cached incident for controller, unless it is held or the cache is older than a write.
func TryLock(ctx context.Context, controller string, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)

	storedMutex, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))

	mutex := storedMutex.(*sync.Mutex)
	if !lockOrWait(mutex, incident.Name, controller) {
		logger.V(4).Info("Requeued the pass: another pass holds the lock of the Incident",
			"node", incidentv1alpha1.NodeName(&incident.Spec))

		return false
	}

	storedVersion, recorded := incidents.versions.Load(incident.Name)
	if !recorded {
		return true
	}

	written := storedVersion.(string)

	order, err := resourceversion.CompareResourceVersion(incident.ResourceVersion, written)
	if err != nil {
		unlock(mutex, incident.Name)
		logger.Error(err, "Failed to compare the cached Incident with the last write under its lock, so the pass requeues",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"cached", incident.ResourceVersion,
			"written", written)

		return false
	}

	if order < 0 {
		waitForCache(ctx, controller, incident.Name)
		unlock(mutex, incident.Name)
		logger.V(4).Info("Requeued the pass: the cache does not have the last write of the Incident yet",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"cached", incident.ResourceVersion,
			"written", written)

		return false
	}

	return true
}

// lockOrWait locks mutex, or records controller as a waiter for the unlock of the Incident name, and tries mutex again.
func lockOrWait(mutex *sync.Mutex, name string, controller string) bool {
	if mutex.TryLock() {
		return true
	}

	storedWaiters, _ := incidents.unlockWaiters.LoadOrStore(name, &waitList{})
	storedWaiters.(*waitList).add(controller)

	return mutex.TryLock()
}

// waitForCache records controller as a waiter for the last write of the Incident name, and then reads the cache again.
func waitForCache(ctx context.Context, controller string, name string) {
	storedWaiters, _ := incidents.cacheWaiters.LoadOrStore(name, &waitList{})
	storedWaiters.(*waitList).add(controller)

	cache := incidentCache.Load()
	if cache == nil {
		return
	}

	cached := &incidentv1alpha1.Incident{}

	err := (*cache).Get(ctx, client.ObjectKey{Name: name}, cached, client.UnsafeDisableDeepCopy)
	if apierrors.IsNotFound(err) {
		return
	}

	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to read the Incident from the cache after the record of a waiter",
			"node", name)

		return
	}

	cacheGot(cached)
}

// cacheGot wakes the waiters for the last write of the Incident obj, a version from the cache, when obj has the write.
func cacheGot(obj any) {
	incident, isIncident := obj.(*incidentv1alpha1.Incident)
	if !isIncident {
		return
	}

	storedWaiters, waiting := incidents.cacheWaiters.Load(incident.Name)
	if !waiting {
		return
	}

	storedVersion, recorded := incidents.versions.Load(incident.Name)
	if !recorded {
		return
	}

	order, err := resourceversion.CompareResourceVersion(incident.ResourceVersion, storedVersion.(string))

	hasWrite := err == nil && order >= 0
	if !hasWrite {
		return
	}

	for _, controller := range storedWaiters.(*waitList).take() {
		wake(controller, incident.Name)
	}
}

// Unlock unlocks the mutex of incident, which the pass locked with TryLock, and then wakes each waiter for the unlock.
func Unlock(incident *incidentv1alpha1.Incident) {
	storedMutex, _ := incidents.mutexes.Load(incident.Name)
	unlock(storedMutex.(*sync.Mutex), incident.Name)
}

// unlock unlocks mutex, the mutex of the Incident name, and then wakes each waiter for the unlock of the Incident.
func unlock(mutex *sync.Mutex, name string) {
	mutex.Unlock()

	storedWaiters, found := incidents.unlockWaiters.Load(name)
	if !found {
		return
	}

	for _, controller := range storedWaiters.(*waitList).take() {
		wake(controller, name)
	}
}

// Record keeps the resourceVersion of reply, a write of an Incident in the pass that holds its mutex; nil is no write.
func Record(reply *unstructured.Unstructured) {
	if reply == nil {
		return
	}

	incidents.versions.Store(reply.GetName(), reply.GetResourceVersion())
}

// Remove deletes the mutex, left locked, the version and the waiters of the Incident name; false: a pass holds it.
func Remove(name string) bool {
	storedMutex, found := incidents.mutexes.Load(name)
	if !found {
		forget(name)

		return true
	}

	mutex := storedMutex.(*sync.Mutex)
	if !mutex.TryLock() {
		return false
	}

	incidents.mutexes.CompareAndDelete(name, mutex)
	forget(name)

	return true
}

// forget deletes the version and the waiters of the Incident name.
func forget(name string) {
	incidents.versions.Delete(name)
	incidents.unlockWaiters.Delete(name)
	incidents.cacheWaiters.Delete(name)
}

// add records controller, once.
func (w *waitList) add(controller string) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !slices.Contains(w.controllers, controller) {
		w.controllers = append(w.controllers, controller)
	}
}

// take returns the controllers, and leaves none.
func (w *waitList) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	controllers := w.controllers
	w.controllers = nil

	return controllers
}

// wake sends a wake for the Incident name to the source of controller, unless it has no source or its channel is full.
func wake(controller string, name string) {
	storedChannel, found := wakeChannels.Load(controller)
	if !found {
		return
	}

	incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}

	select {
	case storedChannel.(chan wakeEvent) <- wakeEvent{Object: incident}:
	default:
	}
}
