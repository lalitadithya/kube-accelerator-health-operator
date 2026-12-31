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
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter numbers the Incidents of the specs: the specs share the locks of the package.
var nameCounter atomic.Int64

// specController is the controller of the reconciles of the specs.
const specController = "spec"

// uniqueName returns the name of the Incident of one spec.
func uniqueName() string {
	return fmt.Sprintf("node-%d", nameCounter.Add(1))
}

// cachedAt returns the Incident name as a cache has it at version.
func cachedAt(name, version string) *incidentv1alpha1.Incident {
	return &incidentv1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: version},
		Spec:       incidentv1alpha1.IncidentSpec{NodeMeta: &incidentv1alpha1.NodeMeta{Name: name, UID: "node-uid"}},
	}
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

// expectLocked checks that TryLock locks the mutex of incident for controller.
func expectLocked(ctx context.Context, controller string, incident *incidentv1alpha1.Incident) {
	GinkgoHelper()

	locked, _, err := TryLock(ctx, controller, incident)
	Expect(err).NotTo(HaveOccurred())
	Expect(locked).To(BeTrue())
}

// expectRefused checks that TryLock refuses incident for controller, with the result refusal and no error.
func expectRefused(
	ctx context.Context,
	controller string,
	incident *incidentv1alpha1.Incident,
	refusal reconcile.Result,
) {
	GinkgoHelper()

	locked, result, err := TryLock(ctx, controller, incident)
	Expect(err).NotTo(HaveOccurred())
	Expect(locked).To(BeFalse())
	Expect(result).To(Equal(refusal))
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
	It("adds at the unlock the Incident to the workqueue of each controller whose reconcile the held mutex refused, "+
		"and of no other controller",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			refused := []string{"refused-" + uniqueName(), "refused-" + uniqueName()}
			other := "other-" + uniqueName()

			queues := map[string]workqueue.TypedRateLimitingInterface[reconcile.Request]{}
			for _, controller := range append([]string{other}, refused...) {
				queues[controller] = startWakes(ctx, controller)
			}

			expectLocked(ctx, specController, incident)

			for _, controller := range refused {
				expectRefused(ctx, controller, incident, reconcile.Result{})
			}

			Unlock(incident)

			for _, controller := range refused {
				Expect(queues[controller].Len()).To(Equal(1), controller)

				request, _ := queues[controller].Get()
				Expect(request).To(Equal(reconcile.Request{NamespacedName: types.NamespacedName{Name: incident.Name}}))
			}

			Consistently(queues[other].Len).WithTimeout(100*time.Millisecond).Should(BeZero(), other)
		})

	It("refuses with RequeueDelay a cached Incident older than the last recorded write, and returns an error for a "+
		"version that does not compare; it leaves the mutex free, and gives it at that version or a newer one",
		func(ctx SpecContext) {
			name := uniqueName()
			expectLocked(ctx, specController, cachedAt(name, "10"))
			Record(replyAt(name, "12"))
			Unlock(cachedAt(name, "10"))

			expectRefused(ctx, specController, cachedAt(name, "11"), reconcile.Result{RequeueAfter: RequeueDelay})

			locked, _, err := TryLock(ctx, specController, cachedAt(name, "not-a-version"))
			Expect(err).To(MatchError(ContainSubstring("failed to compare the cached resourceVersion not-a-version")))
			Expect(locked).To(BeFalse())

			for _, version := range []string{"12", "13"} {
				expectLocked(ctx, specController, cachedAt(name, version))
				Unlock(cachedAt(name, version))
			}
		})

	It("deletes the entries of a deleted Incident, also from a tombstone, so that a recorded write refuses no later "+
		"Incident of the node",
		func(ctx SpecContext) {
			for _, deleted := range []func(name string) any{
				func(name string) any { return cachedAt(name, "12") },
				func(name string) any { return toolscache.DeletedFinalStateUnknown{Key: name} },
			} {
				name := uniqueName()
				expectLocked(ctx, specController, cachedAt(name, "10"))
				Record(replyAt(name, "12"))
				Unlock(cachedAt(name, "10"))
				expectRefused(ctx, specController, cachedAt(name, "11"), reconcile.Result{RequeueAfter: RequeueDelay})

				forgetDeleted(deleted(name))

				for entriesName, entries := range map[string]*sync.Map{
					"mutexes":       &incidents.mutexes,
					"versions":      &incidents.versions.Map,
					"unlockWaiters": &incidents.unlockWaiters,
				} {
					Expect(hasEntry(entries, name)).To(BeFalse(), entriesName)
				}

				expectLocked(ctx, specController, cachedAt(name, "5"))
				Unlock(cachedAt(name, "5"))
			}
		})

	It("keeps at the delete of an Incident the mutex that a reconcile holds until its unlock, and refuses a reconcile "+
		"that loaded the mutex before the delete: the next try of each gets a new mutex",
		func(ctx SpecContext) {
			holder := cachedAt(uniqueName(), "10")
			expectLocked(ctx, specController, holder)
			held := mutexOf(holder.Name)

			forgetDeleted(holder)

			Expect(mutexOf(holder.Name)).To(BeIdenticalTo(held))
			Unlock(holder)
			expectLocked(ctx, specController, holder)
			Unlock(holder)

			loader := cachedAt(uniqueName(), "10")
			storedMutex, _ := incidents.mutexes.LoadOrStore(loader.Name, new(sync.Mutex))
			loaded := storedMutex.(*sync.Mutex)

			forgetDeleted(loader)

			Expect(loaded.TryLock()).To(BeFalse(), "the delete leaves the deleted mutex locked")
			expectLocked(ctx, specController, loader)
			Unlock(loader)
		})
})
