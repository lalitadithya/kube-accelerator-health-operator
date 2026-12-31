package lock

import (
	"sync"
	"time"

	stage "github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// RequeueDelay is the wait of a reconcile that the lock refused because the cache is older than the last write.
const RequeueDelay = 500 * time.Millisecond

// locks holds the mutex, the resourceVersion of the last recorded write and the waiters of each Incident, by name.
type locks struct {
	// mutexes maps the name of each Incident to its *sync.Mutex.
	mutexes sync.Map
	// versions holds the resourceVersion of the last recorded write of each Incident.
	versions stage.WrittenVersions
	// unlockWaiters maps the name of each Incident to the *waitList of the controllers that wait for its unlock.
	unlockWaiters sync.Map
}
