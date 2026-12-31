package lock

import (
	"context"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// incidents are the locks of the process.
	incidents locks
	// wakeQueues maps the name of each controller to the workqueue that the Start of its source of Wakes got.
	wakeQueues sync.Map
)

// Wakes returns the source of the unlock wakes of controller, which adds each wake to the workqueue of controller.
func Wakes(controller string) source.TypedSource[reconcile.Request] {
	return wakeSource{controller: controller}
}

// ForgetOnDelete adds a handler to the Incident informer of cache that deletes the entries of each deleted Incident.
func ForgetOnDelete(ctx context.Context, cache ctrlcache.Cache) error {
	informer, err := cache.GetInformer(ctx, &incidentv1alpha1.Incident{})
	if err != nil {
		return fmt.Errorf("failed to get the informer of the Incidents: %w", err)
	}

	_, err = informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{DeleteFunc: forgetDeleted})
	if err != nil {
		return fmt.Errorf("failed to add the handler of the deletes to the informer of the Incidents: %w", err)
	}

	return nil
}

// TryLock locks the mutex of the cached incident for controller, or returns the result of the refused reconcile.
func TryLock(
	ctx context.Context,
	controller string,
	incident *incidentv1alpha1.Incident,
) (locked bool, refused reconcile.Result, err error) {
	logger := klog.FromContext(ctx)

	storedMutex, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))

	mutex := storedMutex.(*sync.Mutex)
	if !lockOrWait(mutex, incident.Name, controller) {
		logger.V(4).Info("Skipped the reconcile: another reconcile holds the lock of the Incident, and its unlock "+
			"queues the Incident again",
			"node", incident.Spec.NodeMeta.Name)

		return false, reconcile.Result{}, nil
	}

	cacheBehind, err := incidents.versions.CacheBehind(ctx, incident.Name, incident.ResourceVersion)
	if err != nil {
		unlock(mutex, incident.Name)

		return false, reconcile.Result{}, fmt.Errorf("failed to check the cached Incident: %w", err)
	}

	if cacheBehind {
		unlock(mutex, incident.Name)

		return false, reconcile.Result{RequeueAfter: RequeueDelay}, nil
	}

	return true, reconcile.Result{}, nil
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

// Unlock unlocks the mutex of incident, which the reconcile locked with TryLock, and then wakes each waiter.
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

// Record keeps the resourceVersion of reply, a write of an Incident in the reconcile that holds its mutex; nil: none.
func Record(reply *unstructured.Unstructured) {
	if reply == nil {
		return
	}

	incidents.versions.Store(reply.GetName(), reply.GetResourceVersion())
}

// forgetDeleted deletes the entries of the deleted Incident obj; a held mutex stays for the next Incident of the node.
func forgetDeleted(obj any) {
	name, err := toolscache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		return
	}

	if storedMutex, found := incidents.mutexes.Load(name); found {
		mutex := storedMutex.(*sync.Mutex)
		if mutex.TryLock() {
			incidents.mutexes.CompareAndDelete(name, mutex)
		}
	}

	incidents.versions.Delete(name)
	incidents.unlockWaiters.Delete(name)
}

// wake adds a request for the Incident name to the workqueue of controller, unless its source of Wakes never started.
func wake(controller string, name string) {
	storedQueue, found := wakeQueues.Load(controller)
	if !found {
		return
	}

	request := reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}
	storedQueue.(workqueue.TypedRateLimitingInterface[reconcile.Request]).Add(request)
}
