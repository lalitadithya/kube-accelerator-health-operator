package mvcc_test

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/watch"
)

var _ = Describe("The storage layer", func() {
	It("sends the events of a watch from the revision of a list after 1200 writes: the change stream sends them in "+
		"order, then the new writes. The store compacts nothing", func(ctx SpecContext) {
		s := newStore(ctx)
		start := list(ctx, s)
		create(ctx, s, "old", 1200)

		w := watchFrom(ctx, s, start)

		for i := range 1200 {
			var event watch.Event
			Eventually(w.ResultChan()).Should(Receive(&event))
			Expect(event.Type).To(Equal(watch.Added))
			Expect(event.Object).To(HaveField("ResourceVersion", BeEquivalentTo(fmt.Sprint(i+2))))
		}

		last := create(ctx, s, "new", 1)

		var event watch.Event
		Eventually(w.ResultChan()).Should(Receive(&event))
		Expect(event.Object).To(HaveField("ResourceVersion", last))
		Expect(s.CompactRevision()).To(BeZero())
	})

	It("sends each write once after a time with no write: the stream waits on the server, and sends no write twice",
		func(ctx SpecContext) {
			s := newStore(ctx)
			start := create(ctx, s, "before", 3)
			w := watchFrom(ctx, s, start)

			Consistently(w.ResultChan()).WithTimeout(1500 * time.Millisecond).ShouldNot(Receive())

			last := create(ctx, s, "after", 1)

			var event watch.Event
			Eventually(w.ResultChan()).Should(Receive(&event))
			Expect(event.Object).To(HaveField("ResourceVersion", last))
			Consistently(w.ResultChan()).WithTimeout(1500 * time.Millisecond).ShouldNot(Receive())
		})
})
