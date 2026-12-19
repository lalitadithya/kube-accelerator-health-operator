package mvcc_test

import (
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// remove deletes the Pod ns/name from the store, with no suggestion.
func remove(ctx SpecContext, s storage.Interface, name string) {
	GinkgoHelper()

	Expect(s.Delete(ctx, "/pods/ns/"+name, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
		storage.DeleteOptions{})).To(Succeed())
}

// deletes waits until the watch has sent n DELETED events.
func deletes(w watch.Interface, n int) {
	GinkgoHelper()

	for seen := 0; seen < n; {
		select {
		case e := <-w.ResultChan():
			if e.Type == watch.Deleted {
				seen++
			}
		case <-time.After(10 * time.Second):
			Fail(fmt.Sprintf("the watch sent %d of %d deletes", seen, n))
		}
	}
}

// listInPages lists all the Pods of the store in pages of size, as the watch cache lists, and returns the
// resourceVersion of the list.
func listInPages(ctx SpecContext, s *mvcc.Store, size int64) string {
	GinkgoHelper()

	predicate := storage.SelectionPredicate{Label: labels.Everything(), Field: fields.Everything(), Limit: size}
	page := &example.PodList{}
	Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: predicate}, page)).To(Succeed())

	for revision := page.ResourceVersion; page.Continue != ""; {
		predicate.Continue = page.Continue
		page = &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: predicate}, page)).
			To(Succeed())
		Expect(page.ResourceVersion).To(Equal(revision))
	}

	return page.ResourceVersion
}

var _ = Describe("The versions of the storage layer", func() {
	// The store keeps the create revision of each version that it reads, writes or watches. Then an update with a
	// suggestion of the watch cache needs no read. The specs check that the keys of deleted objects do not stay.

	It("removes the keys that another apiserver deleted while the watch was down, at the next list of the resource",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			s := newStoreOver(openDriver(ctx, database))
			other := newStoreOver(openDriver(ctx, database))

			w := watchFrom(ctx, s, create(ctx, s, "gone", 50))
			w.Stop()
			Expect(mvcc.VersionsLen(s)).To(Equal(50))

			for i := range 50 {
				remove(ctx, other, fmt.Sprintf("gone-%04d", i))
			}

			// The watch cache lists again, and watches from the list.
			again := watchFrom(ctx, s, list(ctx, s))
			create(ctx, s, "live", 1)
			Eventually(again.ResultChan()).Should(Receive())

			Expect(mvcc.VersionsLen(s)).To(Equal(1))
		})

	It("removes the keys that another apiserver deleted while the watch was down, at the next list of the resource in "+
		"pages: each page removes them in its keys", func(ctx SpecContext) {
		database := replicaSet.NewDatabase()
		s := newStoreOver(openDriver(ctx, database))
		other := newStoreOver(openDriver(ctx, database))

		w := watchFrom(ctx, s, create(ctx, s, "obj", 75))
		w.Stop()
		Expect(mvcc.VersionsLen(s)).To(Equal(75))

		// Two of each three keys go, so each page of the list has deleted keys in its part of the range.
		for i := range 75 {
			if i%3 != 0 {
				remove(ctx, other, fmt.Sprintf("obj-%04d", i))
			}
		}

		// The watch cache lists again in pages, and watches from the list.
		again := watchFrom(ctx, s, listInPages(ctx, s, 10))
		create(ctx, s, "live", 1)
		Eventually(again.ResultChan()).Should(Receive())

		Expect(mvcc.VersionsLen(s)).To(Equal(26))
	})

	It("keeps the keys that the store knows after the revision of a list: a page of a continue token and an exact "+
		"list at an older revision remove only the keys with no later version", func(ctx SpecContext) {
		s := newStore(ctx)
		create(ctx, s, "a", 5)

		predicate := storage.SelectionPredicate{Label: labels.Everything(), Field: fields.Everything(), Limit: 2}
		first := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: predicate}, first)).
			To(Succeed())

		// After the revision of the list: new keys, in the range of the next pages.
		create(ctx, s, "b", 5)
		Expect(mvcc.VersionsLen(s)).To(Equal(10))

		for token := first.Continue; token != ""; {
			predicate.Continue = token
			page := &example.PodList{}
			Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: predicate}, page)).
				To(Succeed())
			token = page.Continue
		}

		exact := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, ResourceVersion: first.ResourceVersion,
			ResourceVersionMatch: metav1.ResourceVersionMatchExact, Predicate: storage.Everything}, exact)).
			To(Succeed())
		Expect(exact.Items).To(HaveLen(5))

		Expect(mvcc.VersionsLen(s)).To(Equal(10), "the keys of the later creates stay")
	})

	It("records no version of a read at an older revision, such as a continue token", func(ctx SpecContext) {
		s := newStore(ctx)
		create(ctx, s, "old", 50)
		w := watchFrom(ctx, s, list(ctx, s))

		page := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true,
			Predicate: storage.SelectionPredicate{Label: labels.Everything(), Field: fields.Everything(), Limit: 1}},
			page)).To(Succeed())
		Expect(page.Continue).NotTo(BeEmpty())

		for i := 1; i < 50; i++ {
			remove(ctx, s, fmt.Sprintf("old-%04d", i))
		}

		deletes(w, 49)
		Expect(mvcc.VersionsLen(s)).To(Equal(1))

		rest := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true,
			Predicate: storage.SelectionPredicate{Label: labels.Everything(), Field: fields.Everything(),
				Continue: page.Continue}}, rest)).To(Succeed())
		Expect(rest.Items).To(HaveLen(49))

		Expect(mvcc.VersionsLen(s)).To(Equal(1))
	})

	It("deletes an object with a suggestion that has no resourceVersion: it reads the object, as etcd3 does",
		func(ctx SpecContext) {
			s := newStore(ctx)
			create(ctx, s, "a", 1)

			suggestion := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "a-0000"}}
			out := &example.Pod{}
			Expect(s.Delete(ctx, "/pods/ns/a-0000", out, nil, storage.ValidateAllObjectFunc, suggestion,
				storage.DeleteOptions{})).To(Succeed())
			Expect(out.Name).To(Equal("a-0000"))

			err := s.Get(ctx, "/pods/ns/a-0000", storage.GetOptions{}, &example.Pod{})
			Expect(storage.IsNotFound(err)).To(BeTrue(), "%v", err)
		})
})
