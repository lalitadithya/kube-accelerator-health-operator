package incidentlock

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RequeueDelay is the wait of a refused pass: most passes and cache delays are shorter, so the next try goes on.
const RequeueDelay = 500 * time.Millisecond

// locks holds the mutex and the resourceVersion of the last recorded write of each Incident, by the Incident name.
type locks struct {
	// mutexes maps the name of each Incident to its *sync.Mutex.
	mutexes sync.Map
	// versions maps the name of each Incident to the resourceVersion of its last recorded write.
	versions sync.Map
}

// incidents are the locks of the process.
var incidents locks

// TryLock locks the mutex of the cached incident, unless another pass holds it or the cache is older than a write.
func TryLock(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx)

	storedMutex, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))

	mutex := storedMutex.(*sync.Mutex)
	if !mutex.TryLock() {
		logger.V(2).Info("Requeued the pass: another pass holds the lock of the Incident",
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
		mutex.Unlock()
		logger.Error(err, "Failed to compare the cached Incident with the last write under its lock, so the pass requeues",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"cached", incident.ResourceVersion,
			"written", written)

		return false
	}

	if order < 0 {
		mutex.Unlock()
		logger.V(2).Info("Requeued the pass: the cache does not have the last write of the Incident yet",
			"node", incidentv1alpha1.NodeName(&incident.Spec),
			"cached", incident.ResourceVersion,
			"written", written)

		return false
	}

	return true
}

// Unlock unlocks the mutex of incident, which the pass locked with TryLock.
func Unlock(incident *incidentv1alpha1.Incident) {
	storedMutex, _ := incidents.mutexes.Load(incident.Name)
	storedMutex.(*sync.Mutex).Unlock()
}

// Record keeps the resourceVersion of reply, a write of an Incident in the pass that holds its mutex; nil is no write.
func Record(reply *unstructured.Unstructured) {
	if reply == nil {
		return
	}

	incidents.versions.Store(reply.GetName(), reply.GetResourceVersion())
}

// Remove deletes the mutex, left locked, and the version of the Incident name; false: a pass holds the mutex.
func Remove(name string) bool {
	storedMutex, found := incidents.mutexes.Load(name)
	if !found {
		incidents.versions.Delete(name)

		return true
	}

	mutex := storedMutex.(*sync.Mutex)
	if !mutex.TryLock() {
		return false
	}

	incidents.mutexes.CompareAndDelete(name, mutex)
	incidents.versions.Delete(name)

	return true
}
