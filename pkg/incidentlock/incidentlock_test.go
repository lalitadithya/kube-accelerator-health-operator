package incidentlock

import (
	"fmt"
	"sync"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nameCounter numbers the Incidents of the specs: the specs share the locks of the package.
var nameCounter atomic.Int64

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

var _ = Describe("The lock of an Incident", func() {
	It("refuses a second pass while a pass holds the mutex, and gives the mutex to the next pass after the unlock",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			Expect(TryLock(ctx, incident)).To(BeTrue())

			Expect(TryLock(ctx, incident)).To(BeFalse())

			Unlock(incident)
			Expect(TryLock(ctx, incident)).To(BeTrue())
			Unlock(incident)
		})

	It("refuses a cached Incident older than the last recorded write and leaves the mutex free, and gives the mutex "+
		"at that version or a newer one",
		func(ctx SpecContext) {
			name := uniqueName()
			Expect(TryLock(ctx, cachedAt(name, "10"))).To(BeTrue())
			Record(replyAt(name, "12"))
			Unlock(cachedAt(name, "10"))

			Expect(TryLock(ctx, cachedAt(name, "11"))).To(BeFalse())

			for _, version := range []string{"12", "13"} {
				Expect(TryLock(ctx, cachedAt(name, version))).To(BeTrue(), "version %s", version)
				Unlock(cachedAt(name, version))
			}
		})

	It("keeps the mutex while a pass holds it, and removes it after the unlock", func(ctx SpecContext) {
		incident := cachedAt(uniqueName(), "10")
		Expect(TryLock(ctx, incident)).To(BeTrue())

		Expect(Remove(incident.Name)).To(BeFalse())
		Expect(mutexOf(incident.Name)).NotTo(BeNil())

		Unlock(incident)
		Expect(Remove(incident.Name)).To(BeTrue())
		Expect(mutexOf(incident.Name)).To(BeNil())
	})

	It("gives a new mutex to a pass after a Remove, with no recorded write", func(ctx SpecContext) {
		name := uniqueName()
		Expect(TryLock(ctx, cachedAt(name, "10"))).To(BeTrue())
		Record(replyAt(name, "12"))
		Unlock(cachedAt(name, "10"))
		removed := mutexOf(name)

		Expect(Remove(name)).To(BeTrue())

		Expect(TryLock(ctx, cachedAt(name, "5"))).To(BeTrue())
		Expect(mutexOf(name)).NotTo(BeIdenticalTo(removed))
		Unlock(cachedAt(name, "5"))
	})

	It("refuses a pass that loaded the mutex before a Remove, and gives its next try a new mutex",
		func(ctx SpecContext) {
			incident := cachedAt(uniqueName(), "10")
			storedMutex, _ := incidents.mutexes.LoadOrStore(incident.Name, new(sync.Mutex))
			loaded := storedMutex.(*sync.Mutex)

			Expect(Remove(incident.Name)).To(BeTrue())

			Expect(loaded.TryLock()).To(BeFalse(), "Remove leaves the removed mutex locked")
			Expect(TryLock(ctx, incident)).To(BeTrue())
			Unlock(incident)
		})
})
