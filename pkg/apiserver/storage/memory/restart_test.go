package memory

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
)

// A restart empties the store, and its revision starts at 1 again. The clients keep the resourceVersions of the
// earlier store, which are newer than the revision of the new store.
var _ = Describe("The store in memory after a restart", func() {
	It("ends a watch from a newer resourceVersion with the error TooLargeResourceVersion, so the client lists again",
		func(ctx SpecContext) {
			w, err := newStore(History).Watch(ctx, "/pods/", storage.ListOptions{ResourceVersion: "5000",
				Predicate: storage.Everything, Recursive: true})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(w.Stop)

			var event watch.Event
			Eventually(w.ResultChan()).Should(Receive(&event))
			Expect(event.Type).To(Equal(watch.Error))
			Expect(storage.IsTooLargeResourceVersion(apierrors.FromObject(event.Object))).To(BeTrue(), "%v",
				event.Object)
			Eventually(w.ResultChan()).Should(BeClosed())
		})

	It("refuses a list and a get with a newer resourceVersion", func(ctx SpecContext) {
		s := newStore(History)

		Expect(storage.IsTooLargeResourceVersion(s.GetList(ctx, "/pods/", storage.ListOptions{ResourceVersion: "5000",
			Predicate: storage.Everything, Recursive: true}, &example.PodList{}))).To(BeTrue())
		Expect(storage.IsTooLargeResourceVersion(s.Get(ctx, "/pods/ns/name",
			storage.GetOptions{ResourceVersion: "5000"}, &example.Pod{}))).To(BeTrue())
	})
})
