package mvcc_test

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// errStream is the error of the watch of a faultyWatcher.
var errStream = errors.New("the change stream is not available")

// faultyWatcher is a MongoDB driver whose watch can fail, or drop its second event.
type faultyWatcher struct {
	*mongodb.Driver

	fail, gap atomic.Bool
}

// Watch implements mvcc.Watcher. A watch that starts while fail is set fails at once. Else it fails at its next event.
func (d *faultyWatcher) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		if d.fail.Load() {
			yield(mvcc.Event{}, errStream)

			return
		}

		sent := 0

		for e, err := range d.Driver.Watch(ctx, after) {
			if err == nil && d.fail.Load() {
				err = errStream
			}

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

// podAttrs returns the labels of a Pod, and its name and namespace as fields.
func podAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	pod, ok := obj.(*example.Pod)
	if !ok {
		return nil, nil, errors.New("not a Pod")
	}

	return pod.Labels, fields.Set{"metadata.name": pod.Name, "metadata.namespace": pod.Namespace}, nil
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

	It("ends a watch with 410 Expired at an error of the driver, so that the watch cache lists again",
		func(ctx SpecContext) {
			driver := &faultyWatcher{Driver: openDriver(ctx, replicaSet.NewDatabase())}
			s := newStoreOver(driver)
			start := create(ctx, s, "before", 1)
			w := watchFrom(ctx, s, start)

			driver.fail.Store(true)
			create(ctx, s, "after", 1)
			expired(w)
		})

	It("serves through the watch cache: after an error of its watch, the cache lists again, and has each write",
		func(ctx SpecContext) {
			driver := &faultyWatcher{Driver: openDriver(ctx, replicaSet.NewDatabase())}
			decorator := mvcc.WithWatchCache(mvcc.NewDecorator(func() (mvcc.Driver, error) { return driver, nil }))

			cached, destroy, err := decorator(&storagebackend.ConfigForResource{Config: storagebackend.Config{
				Codec: codec, EventsHistoryWindow: storagebackend.DefaultEventsHistoryWindow},
				GroupResource: config.GroupResource}, "/pods/", func(obj runtime.Object) (string, error) {
				return storage.NamespaceKeyFunc("/pods/", obj)
			},
				config.NewFunc, func() runtime.Object { return &example.PodList{} }, podAttrs, nil, nil)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(destroy)

			Eventually(cached.ReadinessCheck).Should(Succeed())

			// The cache lists again after each error of its watch, about each second, until the watch works. It is not
			// ready between a failed watch and the next list.
			driver.fail.Store(true)
			create(ctx, cached, "outage", 1)
			Eventually(cached.ReadinessCheck).ShouldNot(Succeed())

			driver.fail.Store(false)
			create(ctx, cached, "after", 1)

			Eventually(func(g Gomega) {
				pods := &example.PodList{}
				g.Expect(cached.GetList(ctx, "/pods/", storage.ListOptions{ResourceVersion: "0", Recursive: true,
					Predicate: storage.Everything}, pods)).To(Succeed())
				g.Expect(pods.Items).To(ConsistOf(HaveField("ObjectMeta.Name", "outage-0000"),
					HaveField("ObjectMeta.Name", "after-0000")))
			}).WithTimeout(30 * time.Second).Should(Succeed())
			Eventually(cached.ReadinessCheck).Should(Succeed())
		})
})

// A new SQLite file on the empty directory of a new pod, or a new database of MongoDB, starts at the revision 1. The
// clients keep the resourceVersions of the earlier database.
var _ = Describe("The storage layer with a resourceVersion of an earlier database", func() {
	It("ends a watch from a resourceVersion after the revision of the database with the error "+
		"TooLargeResourceVersion, so the client lists again", func(ctx SpecContext) {
		w := watchFrom(ctx, newStore(ctx), "5000")

		var event watch.Event
		Eventually(w.ResultChan()).Should(Receive(&event))
		Expect(event.Type).To(Equal(watch.Error))
		Expect(storage.IsTooLargeResourceVersion(apierrors.FromObject(event.Object))).To(BeTrue(), "%v", event.Object)
		Eventually(w.ResultChan()).Should(BeClosed())
	})

	It("refuses a list and a get with a resourceVersion after the revision of the database", func(ctx SpecContext) {
		s := newSQLiteStore(ctx)

		Expect(storage.IsTooLargeResourceVersion(s.GetList(ctx, "/pods/", storage.ListOptions{ResourceVersion: "5000",
			Predicate: storage.Everything, Recursive: true}, &example.PodList{}))).To(BeTrue())
		Expect(storage.IsTooLargeResourceVersion(s.Get(ctx, "/pods/ns/name",
			storage.GetOptions{ResourceVersion: "5000"}, &example.Pod{}))).To(BeTrue())
	})
})
