package mvcc_test

import (
	"context"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// rangeCountingDriver is a MongoDB driver that counts its range reads.
type rangeCountingDriver struct {
	*mongodb.Driver

	// ranges counts the range reads.
	ranges atomic.Int32
}

// Range counts the read, and reads the range of the MongoDB driver.
func (d *rangeCountingDriver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	d.ranges.Add(1)

	return d.Driver.Range(ctx, request)
}

// immutableStore returns the immutable store of NewDecorator for the example Pods over the driver, until the spec ends.
func immutableStore(driver mvcc.Driver) *mvcc.Store {
	GinkgoHelper()

	open := func(*storagebackend.ConfigForResource, string) (mvcc.Driver, error) { return driver, nil }
	decorator := mvcc.NewDecorator("mongodb", true, open)
	resourceConfig := &storagebackend.ConfigForResource{
		Config:        storagebackend.Config{Codec: codec},
		GroupResource: config.GroupResource,
	}

	created, destroy, err := decorator(resourceConfig, config.ResourcePrefix, nil, nil, nil, nil, nil, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(destroy)

	store, isStore := created.(*mvcc.Store)
	Expect(isStore).To(BeTrue(), "the storage is a %T", created)

	return store
}

// The specs of a resource whose objects never change, such as the IncidentReports.
var _ = Describe("An immutable resource of the storage layer", func() {
	It("gives a page with no count of the rest of the list, and takes the number of the objects from the estimate of "+
		"the driver, with no range read",
		func(ctx SpecContext) {
			mongoDriver, err := mongodb.Open(ctx, mongoClient, replicaSet.NewDatabase(), "pods", groupOptions, nil)
			Expect(err).NotTo(HaveOccurred())

			driver := &rangeCountingDriver{Driver: mongoDriver}
			store := immutableStore(driver)
			create(ctx, store, "report", 25)

			options := storage.ListOptions{
				Recursive: true,
				Predicate: storage.SelectionPredicate{
					Label: labels.Everything(),
					Field: fields.Everything(),
					Limit: 10,
				},
			}
			page := &example.PodList{}
			Expect(store.GetList(ctx, "/pods/", options, page)).To(Succeed())
			Expect(page.Items).To(HaveLen(10))
			Expect(page.Continue).NotTo(BeEmpty())
			Expect(page.RemainingItemCount).To(BeNil())

			rangesBefore := driver.ranges.Load()
			stats, err := store.Stats(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(stats.ObjectCount).To(BeEquivalentTo(25))
			Expect(driver.ranges.Load()).To(Equal(rangesBefore), "a range read counts the objects with a scan")
		},
	)
})
