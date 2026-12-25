package postgresql

import (
	"context"
	"fmt"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage/storagebackend"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// rangeCounts is a driver of PostgreSQL that counts its range reads.
type rangeCounts struct {
	*Driver

	// ranges counts the range reads.
	ranges atomic.Int32
}

// Range counts the read, and reads the range of the driver.
func (d *rangeCounts) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	d.ranges.Add(1)

	return d.Driver.Range(ctx, request)
}

// The number of the objects of an immutable resource, such as the IncidentReports, for the metrics of the apiserver.
var _ = Describe("The estimate of the entries of the PostgreSQL driver", func() {
	It("gives the number of the objects of an immutable resource from the statistics of PostgreSQL, with no range read",
		func(ctx SpecContext) {
			driver, err := Open(ctx, client, server.NewSchema(), "pods", groupOptions(client))
			Expect(err).NotTo(HaveOccurred())

			counted := &rangeCounts{Driver: driver}
			open := func() (mvcc.Driver, error) { return counted, nil }
			resourceConfig := &storagebackend.ConfigForResource{
				Config:        storagebackend.Config{Codec: codec},
				GroupResource: schema.GroupResource{Resource: "pods"},
			}

			created, destroy, err := mvcc.Immutable(mvcc.NewDecorator(storageName, open))(
				resourceConfig,
				"/pods/",
				nil,
				nil,
				nil,
				nil,
				nil,
				nil,
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(destroy)

			out := &example.Pod{}

			for number := range 5 {
				pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("report-%d", number)}}
				Expect(created.Create(ctx, "/pods/ns/"+pod.Name, pod, out, 0)).To(Succeed())
			}

			rangesBefore := counted.ranges.Load()
			objectCount := func(g Gomega) int64 {
				stats, err := created.Stats(ctx)
				g.Expect(err).NotTo(HaveOccurred())

				return stats.ObjectCount
			}

			Eventually(objectCount).
				WithContext(ctx).
				WithTimeout(clientTimeout*5).
				Should(BeEquivalentTo(5), "the statistics of PostgreSQL count the rows within a second")
			Expect(counted.ranges.Load()).To(Equal(rangesBefore), "a range read counts the objects with a scan")
		},
	)
})
