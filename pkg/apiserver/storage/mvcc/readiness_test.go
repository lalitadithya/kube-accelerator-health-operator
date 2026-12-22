package mvcc_test

import (
	"context"
	"iter"
	"net/http"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// faultyWatcher is a MongoDB driver whose watch can drop its second event.
type faultyWatcher struct {
	*mongodb.Driver

	// gap makes a watch drop its second event.
	gap atomic.Bool
}

// Watch implements mvcc.Driver. While gap is set, a watch drops its second event.
func (d *faultyWatcher) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		sent := 0

		for e, err := range d.Driver.Watch(ctx, after) {
			if sent++; err == nil && d.gap.Load() && sent == 2 {
				continue
			}

			if !yield(e, err) || err != nil {
				return
			}
		}
	}
}

// expired checks that the next event of the watch is the ERROR event Expired, and that the watch then ends.
func expired(w watch.Interface) {
	GinkgoHelper()

	var event watch.Event
	Eventually(w.ResultChan()).Should(Receive(&event))
	Expect(event.Type).To(Equal(watch.Error))
	Expect(event.Object).To(And(HaveField("Code", BeEquivalentTo(http.StatusGone)),
		HaveField("Reason", metav1.StatusReasonExpired)))
	Eventually(w.ResultChan()).Should(BeClosed())
}

var _ = Describe("The storage layer over a driver whose watch fails", func() {
	It("ends a watch with 410 Expired at a gap in the revisions: no event after the gap reaches it",
		func(ctx SpecContext) {
			driver := &faultyWatcher{Driver: openDriver(ctx, replicaSet.NewDatabase())}
			s := newStoreOver(driver)
			start := create(ctx, s, "before", 1)
			w := watchFrom(ctx, s, start)

			driver.gap.Store(true)
			create(ctx, s, "gap", 3)

			var event watch.Event
			Eventually(w.ResultChan()).Should(Receive(&event))
			Expect(event.Type).To(Equal(watch.Added))
			expired(w)
		})
})
