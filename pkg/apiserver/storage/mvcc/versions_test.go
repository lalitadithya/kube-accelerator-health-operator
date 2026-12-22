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
func remove(ctx SpecContext, s storage.Interface, name string) {
	GinkgoHelper()

	Expect(s.Delete(ctx, "/pods/ns/"+name, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
		storage.DeleteOptions{})).To(Succeed())
}

// listInPages lists all the Pods of the store in pages of size, as the watch cache does, and returns the revision.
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

// The specs of the versions check that the keys of deleted objects do not stay.
var _ = Describe("The versions of the storage layer", func() {
	It("removes the keys that another apiserver deleted while the watch was down, at the next list of the resource in "+
		"pages: each page removes them in its keys", func(ctx SpecContext) {
		database := replicaSet.NewDatabase()
		s := newStoreOver(openDriver(ctx, database))
		other := newStoreOver(openDriver(ctx, database))

		w := watchFrom(ctx, s, create(ctx, s, "obj", 75))
		w.Stop()
		Expect(mvcc.VersionsLen(s)).To(Equal(75))

		for i := range 75 {
			if i%3 != 0 {
				remove(ctx, other, fmt.Sprintf("obj-%04d", i))
			}
		}

		again := watchFrom(ctx, s, listInPages(ctx, s, 10))
		create(ctx, s, "live", 1)
		Eventually(again.ResultChan()).Should(Receive())

		Expect(mvcc.VersionsLen(s)).To(Equal(26))
	})
})
