package incidentlock

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
func TryLock(ctx context.Context, incident *v1alpha1.Incident) bool {
	value, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))

	mutex := value.(*sync.Mutex)
	if !mutex.TryLock() {
		klog.FromContext(ctx).V(2).Info("Requeued the pass: another pass holds the lock of the Incident", "node",
			v1alpha1.NodeName(&incident.Spec))

		return false
	}

	value, recorded := incidents.versions.Load(incident.Name)
	if !recorded {
		return true
	}

	written := value.(string)

	order, err := resourceversion.CompareResourceVersion(incident.ResourceVersion, written)
	if err != nil {
		mutex.Unlock()
		klog.FromContext(ctx).Error(err, "Failed to compare the cached Incident with the last write under its lock, "+
			"so the pass requeues", "node", v1alpha1.NodeName(&incident.Spec), "cached", incident.ResourceVersion,
			"written", written)

		return false
	}

	if order < 0 {
		mutex.Unlock()
		klog.FromContext(ctx).V(2).Info("Requeued the pass: the cache does not have the last write of the Incident "+
			"yet", "node", v1alpha1.NodeName(&incident.Spec), "cached", incident.ResourceVersion, "written", written)

		return false
	}

	return true
}

// Unlock unlocks the mutex of incident, which the pass locked with TryLock.
func Unlock(incident *v1alpha1.Incident) {
	value, _ := incidents.mutexes.Load(incident.Name)
	value.(*sync.Mutex).Unlock()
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
	value, found := incidents.mutexes.Load(name)
	if !found {
		incidents.versions.Delete(name)

		return true
	}

	mutex := value.(*sync.Mutex)
	if !mutex.TryLock() {
		return false
	}

	incidents.mutexes.CompareAndDelete(name, mutex)
	incidents.versions.Delete(name)

	return true
}
