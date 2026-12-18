package mvcc_test

import (
	"fmt"
	"net/http"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/value/encrypt/identity"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
)

var _ = Describe("The storage layer", func() {
	It("refuses a watch with a selector, with sendInitialEvents, or from the resourceVersion 0, with 400",
		func(ctx SpecContext) {
			s := newStore(ctx)
			last := create(ctx, s, "pod", 1)

			selected := storage.Everything
			selected.Label = labels.SelectorFromSet(labels.Set{"app": "a"})

			for _, opts := range []storage.ListOptions{
				{ResourceVersion: last, Recursive: true, Predicate: selected},
				{ResourceVersion: last, Recursive: true, Predicate: storage.Everything, SendInitialEvents: ptr.To(true)},
				{ResourceVersion: last, Recursive: true, Predicate: storage.Everything, SendInitialEvents: ptr.To(false)},
				{ResourceVersion: "0", Recursive: true, Predicate: storage.Everything},
				{ResourceVersion: "", Recursive: true, Predicate: storage.Everything},
			} {
				_, err := s.Watch(ctx, "/pods/", opts)
				Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%+v: %v", opts, err)
			}

			// The reflector of the watch cache lists, and then watches: it never asks for a watch-list.
			Expect(s.IsWatchListSemanticsUnSupported()).To(BeTrue())
		})

	It("refuses each watch over a driver that cannot watch, such as the SQLite driver, with 405", func(ctx SpecContext) {
		s := newSQLiteStore(ctx)
		last := create(ctx, s, "pod", 1)

		_, err := s.Watch(ctx, "/pods/", storage.ListOptions{ResourceVersion: last, Recursive: true,
			Predicate: storage.Everything})
		Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "%v", err)
		Expect(err).To(HaveField("ErrStatus.Code", BeEquivalentTo(http.StatusMethodNotAllowed)))
	})

	It("reads a continue token and a list at an older revision at a time of its state, and answers 410 for an older "+
		"revision whose time is gone: the MongoDB driver keeps no older state", func(ctx SpecContext) {
		s := newStore(ctx)
		create(ctx, s, "pod", 3)

		first := &example.PodList{}
		pred := storage.Everything
		pred.Limit = 1
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, first)).To(Succeed())
		Expect(first.Continue).NotTo(BeEmpty())

		create(ctx, s, "later", 1)

		// The driver recorded the time of the snapshot of the first page.
		next := &example.PodList{}
		pred.Continue = first.Continue
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, next)).To(Succeed())
		Expect(next.ResourceVersion).To(Equal(first.ResourceVersion))

		exact := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything,
			ResourceVersion: first.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact},
			exact)).To(Succeed())
		Expect(exact.Items).To(HaveLen(3))

		// The write after the revision 3 recorded the time of its state in the document of the counter.
		older := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything,
			ResourceVersion: "3", ResourceVersionMatch: metav1.ResourceVersionMatchExact}, older)).To(Succeed())
		Expect(older.Items).To(HaveLen(2))

		// The document keeps the times of the last 1024 revisions: sharedTimes of the MongoDB driver. After 1024 more
		// writes, it has no time of the revision 2, and the process recorded none.
		create(ctx, s, "evict", 1024)

		err := s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything,
			ResourceVersion: "2", ResourceVersionMatch: metav1.ResourceVersionMatchExact}, &example.PodList{})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})

	It("refuses a watch on a closed store", func(ctx SpecContext) {
		s := newStore(ctx)
		last := create(ctx, s, "pod", 1)
		s.Close()

		_, err := s.Watch(ctx, "/pods/", storage.ListOptions{ResourceVersion: last, Recursive: true,
			Predicate: storage.Everything})
		Expect(err).To(MatchError(ContainSubstring("the storage is closed")))
	})

	It("refuses a value transformer: encryption at rest is a feature of the database or of the volume", func() {
		decorator := sqlite.NewDecorator(filepath.Join(GinkgoT().TempDir(), "storage.db"))

		_, _, err := decorator(&storagebackend.ConfigForResource{Config: storagebackend.Config{Codec: codec,
			Transformer: identity.NewEncryptCheckTransformer()}, GroupResource: config.GroupResource}, "/pods/", nil,
			config.NewFunc, func() runtime.Object { return &example.PodList{} }, nil, nil, nil)
		Expect(err).To(MatchError(ContainSubstring("has a value transformer, but it keeps the values as the codec " +
			"encodes them")))
	})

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

			// The server answers each wait of the stream with no event after its await time.
			Consistently(w.ResultChan()).WithTimeout(1500 * time.Millisecond).ShouldNot(Receive())

			last := create(ctx, s, "after", 1)

			var event watch.Event
			Eventually(w.ResultChan()).Should(Receive(&event))
			Expect(event.Object).To(HaveField("ResourceVersion", last))
			Consistently(w.ResultChan()).WithTimeout(1500 * time.Millisecond).ShouldNot(Receive())
		})

	It("sends a write of another process to a watch at once: the change stream of the database has it",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			s := newStoreOver(openDriver(ctx, database))
			start := create(ctx, s, "start", 1)
			w := watchFrom(ctx, s, start)

			// Another driver of the database writes, as another apiserver does.
			data, err := runtime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns",
				Name: "other"}})
			Expect(err).NotTo(HaveOccurred())

			revision, err := openDriver(ctx, database).Write(ctx, "/pods/ns/other", data, 0)
			Expect(err).NotTo(HaveOccurred())

			var event watch.Event
			Eventually(w.ResultChan()).WithTimeout(time.Second).Should(Receive(&event))
			Expect(event.Type).To(Equal(watch.Added))
			Expect(event.Object).To(HaveField("ResourceVersion", fmt.Sprint(revision)))
		})
})
