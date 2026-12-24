package mvcc_test

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
)

// labelPool returns an update that gives the Pod the label pool=watched.
func labelPool(input runtime.Object, _ storage.ResponseMeta) (runtime.Object, *uint64, error) {
	pod, ok := input.(*example.Pod)
	if !ok {
		return nil, nil, fmt.Errorf("the update got a %T", input)
	}

	pod.Labels = map[string]string{"pool": "watched"}

	return pod, nil, nil
}

var _ = Describe("The storage layer", func() {
	It("sends the events of a watch from the revision of a list after 1200 writes: the change stream sends them in "+
		"order, then the new writes. The store compacts nothing",
		func(ctx SpecContext) {
			store := newStore(ctx)
			start := list(ctx, store)
			create(ctx, store, "old", 1200)

			podWatch := watchFrom(ctx, store, start)

			for i := range 1200 {
				var event watch.Event
				Eventually(podWatch.ResultChan()).Should(Receive(&event))
				Expect(event.Type).To(Equal(watch.Added))
				Expect(event.Object).To(HaveField("ResourceVersion", BeEquivalentTo(fmt.Sprint(i+2))))
			}

			last := create(ctx, store, "new", 1)

			var event watch.Event
			Eventually(podWatch.ResultChan()).Should(Receive(&event))
			Expect(event.Object).To(HaveField("ResourceVersion", last))
			Expect(store.CompactRevision()).To(BeZero())
		})

	It("sends each write once after a time with no write: the stream waits on the server, and sends no write twice",
		func(ctx SpecContext) {
			store := newStore(ctx)
			start := create(ctx, store, "before", 3)
			podWatch := watchFrom(ctx, store, start)

			Consistently(podWatch.ResultChan()).
				WithTimeout(1500 * time.Millisecond).
				ShouldNot(Receive())

			last := create(ctx, store, "after", 1)

			var event watch.Event
			Eventually(podWatch.ResultChan()).Should(Receive(&event))
			Expect(event.Object).To(HaveField("ResourceVersion", last))
			Consistently(podWatch.ResultChan()).
				WithTimeout(1500 * time.Millisecond).
				ShouldNot(Receive())
		})

	It("ends a watch with a label selector at an update with 410 Expired: the store does not keep the object before "+
		"the update, so it cannot tell whether the update changes the selection",
		func(ctx SpecContext) {
			store := newStore(ctx)
			start := create(ctx, store, "pod", 1)

			podWatch, err := store.Watch(ctx, "/pods/", storage.ListOptions{
				ResourceVersion: start,
				Recursive:       true,
				Predicate: storage.SelectionPredicate{
					Label:    labels.SelectorFromSet(labels.Set{"pool": "watched"}),
					Field:    fields.Everything(),
					GetAttrs: storage.DefaultNamespaceScopedAttr,
				},
			})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(podWatch.Stop)

			err = store.GuaranteedUpdate(ctx, "/pods/ns/pod-0000", &example.Pod{}, false, nil, labelPool, nil)
			Expect(err).NotTo(HaveOccurred())

			expired(podWatch)
		})
})
