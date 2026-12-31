package mvcc_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// The specs of the most entries that a list with a selector reads: the scan budget of an immutable resource.
var _ = Describe("A list with a selector of the storage layer", func() {
	It("of an immutable resource reads at most the scan budget for each page, ends each page there with a continue "+
		"token, also an empty page, and refuses a list with no limit over the budget",
		func(ctx SpecContext) {
			driver, err := mongodb.Open(ctx, mongoClient, replicaSet.NewDatabase(), "pods", groupOptions, nil)
			Expect(err).NotTo(HaveOccurred())

			store := immutableStore(driver)
			create(ctx, store, "report", 30)
			mvcc.SetMaxScanned(store, 10)

			options := storage.ListOptions{
				Recursive: true,
				Predicate: storage.SelectionPredicate{
					Label:    labels.SelectorFromSet(labels.Set{"app": "absent"}),
					Field:    fields.Everything(),
					Limit:    5,
					GetAttrs: storage.DefaultNamespaceScopedAttr,
				},
			}

			pages := 0

			for {
				page := &example.PodList{}
				Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())
				Expect(page.Items).To(BeEmpty())

				pages++

				if page.Continue == "" {
					break
				}

				options.Predicate.Continue = page.Continue
			}

			Expect(pages).To(Equal(3))

			options.Predicate.Limit = 0
			options.Predicate.Continue = ""
			err = store.GetList(ctx, "/pods/", options, &example.PodList{})
			Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
		},
	)

	It("of a resource whose objects change reads all the entries, also with no limit", func(ctx SpecContext) {
		store := newStore(ctx)
		create(ctx, store, "pod", 30)
		mvcc.SetMaxScanned(store, 10)

		options := storage.ListOptions{
			Recursive: true,
			Predicate: storage.SelectionPredicate{
				Label:    labels.Everything(),
				Field:    fields.OneTermEqualSelector("metadata.name", "pod-0029"),
				Limit:    5,
				GetAttrs: storage.DefaultNamespaceScopedAttr,
			},
		}
		page := &example.PodList{}
		Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())
		Expect(page.Items).To(HaveLen(1))
		Expect(page.Continue).To(BeEmpty())

		options.Predicate.Limit = 0
		page = &example.PodList{}
		Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())
		Expect(page.Items).To(HaveLen(1))
	})
})
