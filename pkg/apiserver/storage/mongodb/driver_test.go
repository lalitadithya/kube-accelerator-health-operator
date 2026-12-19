package mongodb

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The sizes of the deep replay. They are the writes behind the watch, the events between two checks of the memory,
// and the largest growth of the live heap.
const (
	deepReplay     = 20000
	memoryInterval = 2000
	memoryBound    = 32 << 20
)

// open opens the driver of the resource pods in database on c, and closes it at the end of the spec.
func open(ctx context.Context, c *mongo.Client, database string) *Driver {
	GinkgoHelper()

	d, err := Open(ctx, c, database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	return d
}

// write writes value at key through the driver, and returns the revision.
func write(ctx context.Context, d *Driver, key string, value []byte, expected int64) int64 {
	GinkgoHelper()

	revision, err := d.Write(ctx, key, value, expected, mvcc.Previous{})
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// heldWriteAttempts is the number of the attempts of the transaction of heldWrite.
const heldWriteAttempts = 5

// heldWrite starts the transaction of a create of key by another process on c, as the driver writes it, but does not
// commit it. It returns the session of the transaction, and the revision of the create. The timer of the slots of an
// earlier write can update the counter at the same time. Then the transaction fails with a transient error, and
// heldWrite starts it again, as WithTransaction does.
func heldWrite(ctx context.Context, c *mongo.Client, database, key string) (*mongo.Session, int64) {
	GinkgoHelper()

	other := open(ctx, c, database)

	session, err := c.StartSession()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(session.EndSession, context.Background())

	data, err := k8sruntime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "held"}})
	Expect(err).NotTo(HaveOccurred())

	for attempt := 1; ; attempt++ {
		Expect(session.StartTransaction(transactionOptions)).To(Succeed())

		w, err := other.write(mongo.NewSessionContext(ctx, session), encodeKey(key), data, 0, mvcc.Previous{}, nil)
		if err == nil {
			return session, w.revision
		}

		Expect(session.AbortTransaction(ctx)).To(Succeed())

		var serverErr mongo.ServerError
		Expect(errors.As(err, &serverErr) && serverErr.HasErrorLabel(labelTransientTransaction) &&
			attempt < heldWriteAttempts).To(BeTrue(), "the transaction of the held write failed: %v", err)
	}
}

// labelTransientTransaction is the error label of MongoDB for an error after which the whole transaction can run
// again.
const labelTransientTransaction = "TransientTransactionError"

// listAll lists all the Pods of the store, and returns the revision of the list. The driver then knows the cluster
// time of that revision, as after the list of the watch cache.
func listAll(ctx context.Context, s *mvcc.Store) int64 {
	GinkgoHelper()

	list := &example.PodList{}
	Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list)).
		To(Succeed())

	return revisionOf(list.ResourceVersion)
}

// watchFrom starts a watch of all the Pods of the store after revision, and stops it at the end of the spec.
func watchFrom(ctx context.Context, s *mvcc.Store, revision int64) watch.Interface {
	GinkgoHelper()

	w, err := s.Watch(ctx, "/pods/", storage.ListOptions{ResourceVersion: fmt.Sprint(revision), Recursive: true,
		Predicate: storage.Everything})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(w.Stop)

	return w
}

// nextEvent returns the next event of the watch.
func nextEvent(w watch.Interface) watch.Event {
	GinkgoHelper()

	var event watch.Event
	Eventually(w.ResultChan()).Should(Receive(&event))

	return event
}

// snapshotWindow sets minSnapshotHistoryWindowInSeconds of the server of the suite, and sets the old value again at the
// end of the spec.
func snapshotWindow(ctx context.Context, seconds int32) {
	GinkgoHelper()

	admin := server.Admin().Database("admin")

	var old struct {
		Window int32 `bson:"minSnapshotHistoryWindowInSeconds"`
	}

	Expect(admin.RunCommand(ctx, bson.D{{Key: "getParameter", Value: 1},
		{Key: "minSnapshotHistoryWindowInSeconds", Value: 1}}).Decode(&old)).To(Succeed())

	set := func(ctx context.Context, value int32) error {
		return admin.RunCommand(ctx, bson.D{{Key: "setParameter", Value: 1},
			{Key: "minSnapshotHistoryWindowInSeconds", Value: value}}).Err()
	}

	Expect(set(ctx, seconds)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(set(ctx, old.Window)).To(Succeed()) })
}

// podNames returns the names of the Pods of a list, in order.
func podNames(list *example.PodList) []string {
	names := []string{}
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

var _ = Describe("The MongoDB driver in the traps of MongoDB", func() {
	It("keeps the revision for a new driver: a revision never goes back", func(ctx SpecContext) {
		database := server.NewDatabase()
		first := open(ctx, client, database)
		created := write(ctx, first, "/pods/ns/a", []byte("a"), 0)
		write(ctx, first, "/pods/ns/b", []byte("b"), 0)
		deleted := write(ctx, first, "/pods/ns/b", nil, created+1)
		Expect(first.Close()).To(Succeed())

		reopened := open(ctx, client, database)

		current, err := reopened.Revision(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(current).To(Equal(deleted))

		entry, _, err := reopened.Get(ctx, "/pods/ns/a")
		Expect(err).NotTo(HaveOccurred())
		Expect(entry).To(Equal(&mvcc.Entry{Key: "/pods/ns/a", Value: []byte("a"), ModRevision: created,
			CreateRevision: created}))

		Expect(write(ctx, reopened, "/pods/ns/c", []byte("c"), 0)).To(Equal(deleted + 1))
	})

	It("reads an older revision at a time of its state: its own record, or the slot of the counter that the next "+
		"write recorded; else the range is ErrTooOld", func(ctx SpecContext) {
		database := server.NewDatabase()
		d := open(ctx, client, database)
		// Two slots: the slot of a revision holds a later revision after two more writes. The slot of the last write
		// stays pending, so it does not take the slot of updated.
		d.shared = 2
		d.delay = time.Hour

		created := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		updated := write(ctx, d, "/pods/ns/a", []byte("b"), created)

		_, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: updated + 1})
		Expect(err).To(MatchError(mvcc.ErrFutureRevision))

		// The write of updated recorded the time of the state of created.
		first, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: created})
		Expect(err).NotTo(HaveOccurred())
		Expect(first.Entries).To(Equal([]mvcc.Entry{{Key: "/pods/ns/a", Value: []byte("a"), ModRevision: created,
			CreateRevision: created}}))

		at, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: updated, Count: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(at.Entries).To(Equal([]mvcc.Entry{{Key: "/pods/ns/a", Value: []byte("b"), ModRevision: updated,
			CreateRevision: created}}))
		Expect(at.Count).To(BeEquivalentTo(1))

		// Two more writes: the slot of created now holds a later revision, and the slot of updated keeps it.
		changed := write(ctx, d, "/pods/ns/a", []byte("c"), updated)
		write(ctx, d, "/pods/ns/a", []byte("d"), changed)

		// The ranges recorded the times of their snapshots, so the process reads both revisions again.
		again, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: created})
		Expect(err).NotTo(HaveOccurred())
		Expect(again.Entries).To(Equal(first.Entries))

		// Another process has no record: it reads updated from its slot, but created is too old.
		other := open(ctx, client, database)
		other.shared = 2

		fromSlot, err := other.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: updated})
		Expect(err).NotTo(HaveOccurred())
		Expect(fromSlot.Entries).To(Equal(at.Entries))

		_, err = other.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: created})
		Expect(err).To(MatchError(mvcc.ErrTooOld))
	})

	// The aggregator of the kube-apiserver spreads the requests over the replicas of the apiserver. Thus the pages
	// of one list can reach different replicas, with writes between them.
	It("continues a list of one apiserver on another, with writes between the pages: two stores on separate clients",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			s, _ := newStore(ctx, client, database)
			other, _ := newStore(ctx, connect(ctx), database)

			for _, name := range []string{"a", "b", "c"} {
				createPod(ctx, s, name)
			}

			pred := storage.Everything
			pred.Limit = 1

			page := &example.PodList{}
			Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, page)).To(Succeed())

			revision := page.ResourceVersion
			names := podNames(page)

			// The second page goes to the other apiserver, the third back to the first. A write on each apiserver
			// comes before each page.
			stores := []*mvcc.Store{other, s}
			for i := 0; page.Continue != ""; i++ {
				createPod(ctx, s, fmt.Sprintf("later-%d", i))
				createPod(ctx, other, fmt.Sprintf("other-%d", i))

				pred.Continue = page.Continue
				page = &example.PodList{}
				Expect(stores[i%2].GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred},
					page)).To(Succeed())
				Expect(page.ResourceVersion).To(Equal(revision))

				names = append(names, podNames(page)...)
			}

			Expect(names).To(Equal([]string{"a", "b", "c"}))

			// An exact read of the revision of the list on a third apiserver gives the same list.
			third, _ := newStore(ctx, connect(ctx), database)
			exact := &example.PodList{}
			Expect(third.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything,
				ResourceVersion: revision, ResourceVersionMatch: metav1.ResourceVersionMatchExact}, exact)).
				To(Succeed())
			Expect(podNames(exact)).To(Equal([]string{"a", "b", "c"}))
		})

	It("answers a continue token of another apiserver with 410, with no token, when its slot holds a later revision",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			s, d := newStore(ctx, client, database)
			d.shared = 2

			for _, name := range []string{"a", "b", "c"} {
				createPod(ctx, s, name)
			}

			pred := storage.Everything
			pred.Limit = 1

			first := &example.PodList{}
			Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, first)).To(Succeed())

			for _, name := range []string{"d", "e", "f"} {
				createPod(ctx, s, name)
			}

			other, otherDriver := newStore(ctx, connect(ctx), database)
			otherDriver.shared = 2
			pred.Continue = first.Continue

			err := other.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred},
				&example.PodList{})
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

			var status apierrors.APIStatus
			Expect(errors.As(err, &status)).To(BeTrue())
			Expect(status.Status().Continue).To(BeEmpty())

			// The apiserver of the first page still has its record.
			Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred},
				&example.PodList{})).To(Succeed())
		})

	// After SnapshotTooOld at its recorded time, a read uses the newest snapshot and the document of the counter.
	It("answers a continue token after SnapshotTooOld (239) at its recorded time: the next page while its revision "+
		"is current, and 410 when it is older and the counter has no time of it", func(ctx SpecContext) {
		s, d := newStore(ctx, client, server.NewDatabase())
		// Two slots: the slot of a revision holds a later revision after two more writes.
		d.shared = 2

		for _, name := range []string{"a", "b"} {
			createPod(ctx, s, name)
		}

		pred := storage.Everything
		pred.Limit = 1

		first := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, first)).To(Succeed())

		failCommand(ctx, 1, []string{"find"}, bson.D{{Key: "errorCode", Value: codeSnapshotTooOld}})

		pred.Continue = first.Continue
		second := &example.PodList{}
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, second)).To(Succeed())
		Expect(podNames(second)).To(Equal([]string{"b"}))
		Expect(second.ResourceVersion).To(Equal(first.ResourceVersion))

		for _, name := range []string{"c", "d", "e"} {
			createPod(ctx, s, name)
		}

		failCommand(ctx, 1, []string{"find"}, bson.D{{Key: "errorCode", Value: codeSnapshotTooOld}})

		err := s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred}, &example.PodList{})
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})

	// MongoDB keeps the snapshots of minSnapshotHistoryWindowInSeconds, 300 by default. The spec sets a window of one
	// second. The parameter is for the whole server, so the spec needs the container of the suite.
	It("reads the current revision exactly after the snapshot window with no writes, and answers 410 for an older "+
		"revision", func(ctx SpecContext) {
		if server.Container() == "" {
			Skip("the snapshot window is a parameter of the whole server, so the spec needs the container of the suite")
		}

		s, d := newStore(ctx, client, server.NewDatabase())
		older := createPod(ctx, s, "a")
		listAll(ctx, s)
		current := createPod(ctx, s, "b")
		listAll(ctx, s)

		snapshotWindow(ctx, 1)

		// The window passes the recorded time of the current revision: MongoDB refuses a read at that time.
		recorded, ok := d.times.exact(current)
		Expect(ok).To(BeTrue())
		Eventually(ctx, func() bool {
			_, _, _, err := d.rangeAt(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: current},
				&recorded)

			return isSnapshotTooOld(err)
		}).Should(BeTrue())

		exact := func(revision int64) (*example.PodList, error) {
			list := &example.PodList{}

			return list, s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything,
				ResourceVersion: fmt.Sprint(revision), ResourceVersionMatch: metav1.ResourceVersionMatchExact}, list)
		}

		list, err := exact(current)
		Expect(err).NotTo(HaveOccurred())
		Expect(podNames(list)).To(Equal([]string{"a", "b"}))

		_, err = exact(older)
		Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
	})

	It("replaces the whole document at an update, and leaves no tombstone after a delete", func(ctx SpecContext) {
		database := server.NewDatabase()
		d := open(ctx, client, database)
		created := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		updated := write(ctx, d, "/pods/ns/a", []byte("b"), created)

		objects := client.Database(database).Collection("pods" + objectsSuffix)

		var stored bson.M
		Expect(objects.FindOne(ctx, bson.D{}).Decode(&stored)).To(Succeed())
		Expect(stored).To(Equal(bson.M{"_id": encodeKey("/pods/ns/a"), "value": bson.Binary{Data: []byte("b")},
			"rev": updated, "createRev": created}))

		write(ctx, d, "/pods/ns/a", nil, updated)
		Expect(objects.CountDocuments(ctx, bson.D{})).To(BeZero())

		names, err := client.Database(database).ListCollectionNames(ctx, bson.D{})
		Expect(err).NotTo(HaveOccurred())
		Expect(names).To(ConsistOf("pods"+metaSuffix, "pods"+objectsSuffix))
	})

	It("waits for the open transaction of another process that holds the counter, and keeps the revisions of the "+
		"stream dense when it commits", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, _ := newStore(ctx, client, database)
		start := createPod(ctx, s, "first")
		w := watchFrom(ctx, s, start)

		session, held := heldWrite(ctx, connect(ctx), database, "/pods/ns/held")
		Expect(held).To(Equal(start + 1))

		// The write of this process conflicts on the counter. MongoDB runs it again after the other transaction.
		done := make(chan int64, 1)

		go func() {
			defer GinkgoRecover()

			done <- createPod(ctx, s, "waiting")
		}()

		Consistently(done).WithTimeout(time.Second).ShouldNot(Receive())
		Expect(w.ResultChan()).NotTo(Receive())

		Expect(session.CommitTransaction(ctx)).To(Succeed())
		Eventually(done).Should(Receive(Equal(start + 2)))

		Expect(nextEvent(w).Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)))
		Expect(nextEvent(w).Object).To(And(HaveField("ObjectMeta.Name", "waiting"),
			HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+2))))
	})

	It("gives the revision of an aborted transaction of another process to the next write: the stream has no gap",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			s, d := newStore(ctx, client, database)
			start := createPod(ctx, s, "first")
			w := watchFrom(ctx, s, start)

			session, held := heldWrite(ctx, connect(ctx), database, "/pods/ns/held")
			Expect(held).To(Equal(start + 1))

			done := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				done <- createPod(ctx, s, "waiting")
			}()

			Consistently(done).WithTimeout(time.Second).ShouldNot(Receive())
			Expect(session.AbortTransaction(ctx)).To(Succeed())
			Eventually(done).Should(Receive(Equal(start + 1)))

			Expect(nextEvent(w).Object).To(And(HaveField("ObjectMeta.Name", "waiting"),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1))))
			Consistently(w.ResultChan()).WithTimeout(time.Second).ShouldNot(Receive())

			entry, _, err := d.Get(ctx, "/pods/ns/held")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(BeNil())
		})

	It("sends each event to a watch from a list 20,000 revisions behind: the change stream replays them in order, "+
		"with a bounded memory", func(ctx SpecContext) {
		s, d := newStore(ctx, client, server.NewDatabase())
		createPod(ctx, s, "start")
		start := listAll(ctx, s)

		data, err := k8sruntime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns",
			Name: "deep"}})
		Expect(err).NotTo(HaveOccurred())

		for i := range deepReplay {
			write(ctx, d, fmt.Sprintf("/pods/ns/deep-%05d", i), data, 0)
		}

		runtime.GC()

		var memory runtime.MemStats

		runtime.ReadMemStats(&memory)
		baseline := memory.HeapAlloc

		w := watchFrom(ctx, s, start)

		for i := range deepReplay {
			event := nextEvent(w)
			Expect(event.Type).To(Equal(watch.Added))
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1+int64(i))))

			if i%memoryInterval == 0 {
				runtime.GC()
				runtime.ReadMemStats(&memory)
				Expect(memory.HeapAlloc).To(BeNumerically("<", baseline+memoryBound),
					"the live heap grows with the events behind the watch")
			}
		}
	})

	It("refuses a value larger than MaxValueSize with the error of etcd, so the handlers try again with no "+
		"managedFields", func(ctx SpecContext) {
		d := open(ctx, client, server.NewDatabase())

		_, err := d.Write(ctx, "/pods/ns/large", make([]byte, MaxValueSize+1), 0, mvcc.Previous{})
		Expect(err).To(MatchError(errTooLarge))
		Expect(err.Error()).To(Equal("etcdserver: request is too large"))

		// The largest value fits in the document of an object, of its replace, and of its tombstone.
		created := write(ctx, d, "/pods/ns/large", make([]byte, MaxValueSize), 0)
		updated := write(ctx, d, "/pods/ns/large", make([]byte, MaxValueSize), created)
		write(ctx, d, "/pods/ns/large", nil, updated)
	})

	It("keeps each key as its bytes in lowercase hex, also a key that is not UTF-8", func(ctx SpecContext) {
		database := server.NewDatabase()
		d := open(ctx, client, database)
		write(ctx, d, "/pods/a\xff", []byte("v"), 0)

		var o object
		Expect(client.Database(database).Collection("pods"+objectsSuffix).FindOne(ctx, bson.D{}).Decode(&o)).
			To(Succeed())
		Expect(o.Key).To(Equal("2f706f64732f61ff"))
	})

	It("names the collection and the _id of a corrupt object in the answer to an unsafe delete: the operator finds "+
		"the document there", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, d := newStore(ctx, client, database)
		write(ctx, d, "/pods/ns/corrupt", []byte("corrupt"), 0)

		err := s.Delete(ctx, "/pods/ns/corrupt", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
			storage.DeleteOptions{ExpectTransformOrDecodeError: true})
		Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring(`the document of the key "/pods/ns/corrupt" (the _id `+
			`"2f706f64732f6e732f636f7272757074" in the MongoDB collection "%s.pods_objects")`, database)))

		var o object
		Expect(client.Database(database).Collection("pods_objects").FindOne(ctx,
			bson.D{{Key: fieldID, Value: "2f706f64732f6e732f636f7272757074"}}).Decode(&o)).To(Succeed())
		Expect(o.Value).To(Equal([]byte("corrupt")))
	})

	It("opens a resource in several processes at the same time: one counter", func(ctx SpecContext) {
		database := server.NewDatabase()
		drivers := make([]*Driver, 4)
		errs := make([]error, len(drivers))

		var wg sync.WaitGroup
		for i := range drivers {
			c := connect(ctx)

			wg.Go(func() { drivers[i], errs[i] = Open(ctx, c, database, "pods") })
		}

		wg.Wait()

		for i, d := range drivers {
			Expect(errs[i]).NotTo(HaveOccurred())
			DeferCleanup(d.Close)
		}

		for _, d := range drivers {
			Expect(d.Revision(ctx)).To(BeEquivalentTo(1))
		}
	})
})

var _ = Describe("The test harness of MongoDB", func() {
	It("drops the databases of a run on the replica set of a URI at its end, and no other database",
		func(ctx SpecContext) {
			kept := server.NewDatabase()
			open(ctx, client, kept)

			run, err := mongodbtest.Start(ctx, mongodbtest.Options{URI: server.URI})
			Expect(err).NotTo(HaveOccurred())

			dropped := []string{run.NewDatabase(), run.NewDatabase()}
			for _, database := range dropped {
				open(ctx, client, database)
			}

			Expect(run.Stop()).To(Succeed())

			names, err := client.ListDatabaseNames(ctx, bson.D{})
			Expect(err).NotTo(HaveOccurred())
			Expect(names).To(ContainElement(kept))

			for _, database := range dropped {
				Expect(names).NotTo(ContainElement(database))
			}
		})
})
