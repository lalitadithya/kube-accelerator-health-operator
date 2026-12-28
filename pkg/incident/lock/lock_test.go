package lock

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter numbers the Incidents of the specs: the specs share the locks of the package.
var nameCounter atomic.Int64

// specController is the controller of the passes of the specs.
const specController = "spec"

// uniqueName returns the name of the Incident of one spec.
func uniqueName() string {
	return fmt.Sprintf("node-%d", nameCounter.Add(1))
}

// cachedAt returns the Incident name as a cache has it at version.
func cachedAt(name, version string) *incidentv1alpha1.Incident {
	return &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: version}}
}

// replyAt returns the reply of a write that gives the Incident name the version.
func replyAt(name, version string) *unstructured.Unstructured {
	reply := &unstructured.Unstructured{}
	reply.SetName(name)
	reply.SetResourceVersion(version)

	return reply
}

// mutexOf returns the mutex of the Incident name in the map, or nil.
func mutexOf(name string) *sync.Mutex {
	storedMutex, found := incidents.mutexes.Load(name)
	if !found {
		return nil
	}

	return storedMutex.(*sync.Mutex)
}

// hasEntry reports whether entries, a map of the locks, has an entry for the Incident name.
func hasEntry(entries *sync.Map, name string) bool {
	_, found := entries.Load(name)

	return found
}

// startWakes starts the source of the wakes of controller with a new queue, and returns the queue.
func startWakes(ctx context.Context, controller string) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	GinkgoHelper()

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	DeferCleanup(queue.ShutDown)

	Expect(Wakes(controller).Start(ctx, queue)).To(Succeed())

	return queue
}

var _ = Describe("The lock of an Incident", func() {
	It("refuses a second pass while a pass holds the mutex, and gives the mutex to the next pass after the unlock",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			Expect(TryLock(ctx, specController, incident)).To(BeTrue())

			Expect(TryLock(ctx, specController, incident)).To(BeFalse())

			Unlock(incident)
			Expect(TryLock(ctx, specController, incident)).To(BeTrue())
			Unlock(incident)
		})

	It("wakes at the unlock each controller whose pass the held mutex refused, and no other controller",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			refused := []string{"refused-" + uniqueName(), "refused-" + uniqueName()}
			other := "other-" + uniqueName()

			queues := map[string]workqueue.TypedRateLimitingInterface[reconcile.Request]{}
			for _, controller := range append([]string{other}, refused...) {
				queues[controller] = startWakes(ctx, controller)
			}

			Expect(TryLock(ctx, specController, incident)).To(BeTrue())

			for _, controller := range refused {
				Expect(TryLock(ctx, controller, incident)).To(BeFalse(), controller)
			}

			Unlock(incident)

			for _, controller := range refused {
				Eventually(queues[controller].Len).Should(Equal(1), controller)

				request, _ := queues[controller].Get()
				Expect(request).To(Equal(reconcile.Request{NamespacedName: types.NamespacedName{Name: incident.Name}}))
			}

			Consistently(queues[other].Len).WithTimeout(100*time.Millisecond).Should(BeZero(), other)
		})

	It("refuses a cached Incident older than the last recorded write and leaves the mutex free, and gives the mutex "+
		"at that version or a newer one",
		func(ctx SpecContext) {
			name := uniqueName()
			Expect(TryLock(ctx, specController, cachedAt(name, "10"))).To(BeTrue())
			Record(replyAt(name, "12"))
			Unlock(cachedAt(name, "10"))

			Expect(TryLock(ctx, specController, cachedAt(name, "11"))).To(BeFalse())

			for _, version := range []string{"12", "13"} {
				Expect(TryLock(ctx, specController, cachedAt(name, version))).To(BeTrue(), "version %s", version)
				Unlock(cachedAt(name, version))
			}
		})

	It("keeps the mutex while a pass holds it, and removes it after the unlock", func(ctx SpecContext) {
		incident := cachedAt(uniqueName(), "10")
		Expect(TryLock(ctx, specController, incident)).To(BeTrue())

		Expect(Remove(incident.Name)).To(BeFalse())
		Expect(mutexOf(incident.Name)).NotTo(BeNil())

		Unlock(incident)
		Expect(Remove(incident.Name)).To(BeTrue())
		Expect(mutexOf(incident.Name)).To(BeNil())
	})

	It("gives a new mutex to a pass after a Remove, with no recorded write", func(ctx SpecContext) {
		name := uniqueName()
		Expect(TryLock(ctx, specController, cachedAt(name, "10"))).To(BeTrue())
		Record(replyAt(name, "12"))
		Unlock(cachedAt(name, "10"))
		removed := mutexOf(name)

		Expect(Remove(name)).To(BeTrue())

		Expect(TryLock(ctx, specController, cachedAt(name, "5"))).To(BeTrue())
		Expect(mutexOf(name)).NotTo(BeIdenticalTo(removed))
		Unlock(cachedAt(name, "5"))
	})

	It("deletes at the Remove of an Incident the waiter for its last write, and a later event of the cache adds nothing",
		func(ctx SpecContext) {
			name := uniqueName()
			Expect(TryLock(ctx, specController, cachedAt(name, "10"))).To(BeTrue())
			Record(replyAt(name, "12"))
			Unlock(cachedAt(name, "10"))

			Expect(TryLock(ctx, specController, cachedAt(name, "11"))).To(BeFalse())
			Expect(hasEntry(&incidents.cacheWaiters, name)).To(BeTrue(), "the waiter for the write")

			Expect(Remove(name)).To(BeTrue())
			cacheGot(cachedAt(name, "12"))

			entries := map[string]*sync.Map{
				"mutexes":       &incidents.mutexes,
				"versions":      &incidents.versions,
				"unlockWaiters": &incidents.unlockWaiters,
				"cacheWaiters":  &incidents.cacheWaiters,
			}
			for entriesName, incidentEntries := range entries {
				Expect(hasEntry(incidentEntries, name)).To(BeFalse(), entriesName)
			}
		})

	It("refuses a pass that loaded the mutex before a Remove, and gives its next try a new mutex",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			storedMutex, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))
			loaded := storedMutex.(*sync.Mutex)

			Expect(Remove(incident.Name)).To(BeTrue())

			Expect(loaded.TryLock()).To(BeFalse(), "Remove leaves the removed mutex locked")
			Expect(TryLock(ctx, specController, incident)).To(BeTrue())
			Unlock(incident)
		})
})
