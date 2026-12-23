package mongodb

import (
	"context"
	"errors"
	"fmt"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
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

// heldWriteAttempts is the number of the attempts of heldWrite: the timer of the slots can conflict with one.
const heldWriteAttempts = 5

// heldWrite creates key on c in a transaction of another process with no commit, and returns its session and revision.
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

		w, err := other.write(mongo.NewSessionContext(ctx, session), encodeKey(key), data, 0, mvcc.Previous{})
		if err == nil {
			return session, w.revision
		}

		Expect(session.AbortTransaction(ctx)).To(Succeed())

		var serverErr mongo.ServerError
		Expect(errors.As(err, &serverErr) && serverErr.HasErrorLabel(labelTransientTransaction) &&
			attempt < heldWriteAttempts).To(BeTrue(), "the transaction of the held write failed: %v", err)
	}
}

// labelTransientTransaction is the error label of MongoDB for an error after which a transaction can run again.
const labelTransientTransaction = "TransientTransactionError"

// listAll lists all the Pods of the store, and returns the revision of the list, whose time the driver then knows.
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

// snapshotWindow sets minSnapshotHistoryWindowInSeconds of the server of the suite until the end of the spec.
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
	It("answers a continue token of another apiserver with 410, with no token, when its slot holds a later revision, "+
		"and still continues the list on the apiserver of the first page",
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

			Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: pred},
				&example.PodList{})).To(Succeed())
		})

	It("reads the current revision exactly after a snapshot window of one second with no writes, and answers 410 for "+
		"an older revision", func(ctx SpecContext) {
		if server.Container() == "" {
			Skip("the snapshot window is a parameter of the whole server, so the spec needs the container of the suite")
		}

		s, d := newStore(ctx, client, server.NewDatabase())
		older := createPod(ctx, s, "a")
		listAll(ctx, s)
		current := createPod(ctx, s, "b")
		listAll(ctx, s)

		snapshotWindow(ctx, 1)

		recorded, ok := d.times.exact(current)
		Expect(ok).To(BeTrue())
		Eventually(ctx, func() bool {
			_, _, _, err := d.rangeAt(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: current},
				&recorded)

			return isSnapshotTooOld(err)
		}).WithTimeout(eventuallyTimeout).WithPolling(pollingInterval).Should(BeTrue())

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

	It("refuses a value larger than MaxValueSize with the error of etcd, so the handlers try again with no "+
		"managedFields, and creates, replaces and deletes a value of MaxValueSize", func(ctx SpecContext) {
		d := open(ctx, client, server.NewDatabase())

		_, err := d.Write(ctx, "/pods/ns/large", make([]byte, MaxValueSize+1), 0, mvcc.Previous{})
		Expect(err).To(MatchError(errTooLarge))
		Expect(err.Error()).To(Equal("etcdserver: request is too large"))

		created := write(ctx, d, "/pods/ns/large", make([]byte, MaxValueSize), 0)
		updated := write(ctx, d, "/pods/ns/large", make([]byte, MaxValueSize), created)
		write(ctx, d, "/pods/ns/large", nil, updated)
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
