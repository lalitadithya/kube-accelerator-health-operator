package mvcc_test

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// remove deletes the Pod ns/name from the store, with no suggestion.
func remove(ctx SpecContext, store storage.Interface, name string) {
	GinkgoHelper()

	err := store.Delete(
		ctx,
		"/pods/ns/"+name,
		&example.Pod{},
		nil,
		storage.ValidateAllObjectFunc,
		nil,
		storage.DeleteOptions{},
	)
	Expect(err).NotTo(HaveOccurred())
}

// listInPages lists all the Pods of the store in pages of size, as the watch cache does, and returns the revision.
func listInPages(ctx SpecContext, store *mvcc.Store, size int64) string {
	GinkgoHelper()

	options := storage.ListOptions{
		Recursive: true,
		Predicate: storage.SelectionPredicate{
			Label: labels.Everything(),
			Field: fields.Everything(),
			Limit: size,
		},
	}
	page := &example.PodList{}
	Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())

	for revision := page.ResourceVersion; page.Continue != ""; {
		options.Predicate.Continue = page.Continue
		page = &example.PodList{}
		Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())
		Expect(page.ResourceVersion).To(Equal(revision))
	}

	return page.ResourceVersion
}

// The specs of the versions check that the keys of deleted objects do not stay.
var _ = Describe("The versions of the storage layer", func() {
	It("removes the keys that another apiserver deleted while the watch was down, at the next list of the resource in "+
		"pages: each page removes them in its keys",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			store := newStoreOver(openDriver(ctx, database))
			other := newStoreOver(openDriver(ctx, database))

			podWatch := watchFrom(ctx, store, create(ctx, store, "obj", 75))
			podWatch.Stop()
			Expect(mvcc.VersionsLen(store)).To(Equal(75))

			for i := range 75 {
				if i%3 != 0 {
					remove(ctx, other, fmt.Sprintf("obj-%04d", i))
				}
			}

			again := watchFrom(ctx, store, listInPages(ctx, store, 10))
			create(ctx, store, "live", 1)
			Eventually(again.ResultChan()).Should(Receive())

			Expect(mvcc.VersionsLen(store)).To(Equal(26))
		})
})
