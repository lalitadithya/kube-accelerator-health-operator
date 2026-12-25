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
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// open opens the driver of the resource pods in database on mongoClient, and closes it at the end of the spec.
func open(ctx context.Context, mongoClient *mongo.Client, database string) *Driver {
	GinkgoHelper()

	driver, err := Open(ctx, mongoClient, database, "pods", groupOptions)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// write writes value at key through the driver, and returns the revision.
func write(ctx context.Context, driver *Driver, key string, value []byte, expected int64) int64 {
	GinkgoHelper()

	revision, err := driver.Write(ctx, key, value, expected)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// heldWriteAttempts is the number of the attempts of heldWrite: the timer of the slots can conflict with one.
const heldWriteAttempts = 5

// heldWrite creates key in a transaction of another process with no commit, and returns its session and revision.
func heldWrite(ctx context.Context, mongoClient *mongo.Client, database, key string) (*mongo.Session, int64) {
	GinkgoHelper()

	other := open(ctx, mongoClient, database)

	session, err := mongoClient.StartSession()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(session.EndSession, context.Background())

	data, err := runtime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "held"}})
	Expect(err).NotTo(HaveOccurred())

	for attempt := 1; ; attempt++ {
		Expect(session.StartTransaction(transactionOptions)).To(Succeed())

		revision, err := holdCreate(mongo.NewSessionContext(ctx, session), other, encodeKey(key), data)
		if err == nil {
			return session, revision
		}

		Expect(session.AbortTransaction(ctx)).To(Succeed())

		transient := hasErrorLabel(err, labelTransientTransaction)
		Expect(transient && attempt < heldWriteAttempts).To(BeTrue(), "the transaction of the held write failed: %v", err)
	}
}

// holdCreate increments the counter of driver and inserts the document of id in the transaction of ctx, as a create.
func holdCreate(ctx context.Context, driver *Driver, id string, data []byte) (int64, error) {
	incrementedValue := options.FindOneAndUpdate().
		SetReturnDocument(options.After).
		SetProjection(counterValue)

	var counter counterDocument

	err := driver.meta.FindOneAndUpdate(ctx, counterFilter, driver.increment(1), incrementedValue).Decode(&counter)
	if err != nil {
		return 0, fmt.Errorf("failed to increment the counter: %w", err)
	}

	if _, err := driver.objects.InsertOne(ctx, document(id, data, counter.Value, counter.Value, false)); err != nil {
		return 0, fmt.Errorf("failed to insert the document: %w", err)
	}

	return counter.Value, nil
}

// listAll lists all the Pods of the store, and returns the revision of the list, whose time the driver then knows.
func listAll(ctx context.Context, store *mvcc.Store) int64 {
	GinkgoHelper()

	list := &example.PodList{}
	listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
	Expect(store.GetList(ctx, "/pods/", listOptions, list)).To(Succeed())

	return revisionOf(list.ResourceVersion)
}

// listExact lists all the Pods of the store at exactly revision.
func listExact(ctx context.Context, store *mvcc.Store, revision int64) (*example.PodList, error) {
	list := &example.PodList{}
	listOptions := storage.ListOptions{
		Recursive:            true,
		Predicate:            storage.Everything,
		ResourceVersion:      fmt.Sprint(revision),
		ResourceVersionMatch: metav1.ResourceVersionMatchExact,
	}

	if err := store.GetList(ctx, "/pods/", listOptions, list); err != nil {
		return nil, fmt.Errorf("failed to list the Pods at the revision %d: %w", revision, err)
	}

	return list, nil
}

// podsAt returns the request of a range of all the Pods at revision.
func podsAt(revision int64) mvcc.RangeRequest {
	return mvcc.RangeRequest{
		Start:    "/pods/",
		End:      "/pods0",
		Revision: revision,
	}
}

// watchFrom starts a watch of all the Pods of the store after revision, and stops it at the end of the spec.
func watchFrom(ctx context.Context, store *mvcc.Store, revision int64) watch.Interface {
	GinkgoHelper()

	watcher, err := store.Watch(ctx, "/pods/", storage.ListOptions{
		ResourceVersion: fmt.Sprint(revision),
		Recursive:       true,
		Predicate:       storage.Everything,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(watcher.Stop)

	return watcher
}

// nextEvent returns the next event of the watch.
func nextEvent(watcher watch.Interface) watch.Event {
	GinkgoHelper()

	var event watch.Event
	Eventually(watcher.ResultChan()).Should(Receive(&event))

	return event
}

// snapshotWindow sets minSnapshotHistoryWindowInSeconds of the server of the suite until the end of the spec.
func snapshotWindow(ctx context.Context, seconds int32) {
	GinkgoHelper()

	admin := server.Admin().Database("admin")
	getWindow := bson.D{
		{Key: "getParameter", Value: 1},
		{Key: "minSnapshotHistoryWindowInSeconds", Value: 1},
	}

	var original struct {
		Window int32 `bson:"minSnapshotHistoryWindowInSeconds"`
	}

	Expect(admin.RunCommand(ctx, getWindow).Decode(&original)).To(Succeed())
	Expect(setSnapshotWindow(ctx, admin, seconds)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(setSnapshotWindow(ctx, admin, original.Window)).To(Succeed()) })
}

// setSnapshotWindow sets minSnapshotHistoryWindowInSeconds of the server of admin.
func setSnapshotWindow(ctx context.Context, admin *mongo.Database, seconds int32) error {
	setWindow := bson.D{
		{Key: "setParameter", Value: 1},
		{Key: "minSnapshotHistoryWindowInSeconds", Value: seconds},
	}

	if err := admin.RunCommand(ctx, setWindow).Err(); err != nil {
		return fmt.Errorf("failed to set the snapshot window: %w", err)
	}

	return nil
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
			store, driver := newStore(ctx, client, database)
			driver.shared = 2

			for _, name := range []string{"a", "b", "c"} {
				createPod(ctx, store, name)
			}

			predicate := storage.Everything
			predicate.Limit = 1
			firstPage := storage.ListOptions{Recursive: true, Predicate: predicate}

			first := &example.PodList{}
			Expect(store.GetList(ctx, "/pods/", firstPage, first)).To(Succeed())

			for _, name := range []string{"d", "e", "f"} {
				createPod(ctx, store, name)
			}

			other, otherDriver := newStore(ctx, connect(ctx), database)
			otherDriver.shared = 2
			predicate.Continue = first.Continue
			nextPage := storage.ListOptions{Recursive: true, Predicate: predicate}

			err := other.GetList(ctx, "/pods/", nextPage, &example.PodList{})
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

			var status apierrors.APIStatus
			Expect(errors.As(err, &status)).To(BeTrue())
			Expect(status.Status().Continue).To(BeEmpty())

			Expect(store.GetList(ctx, "/pods/", nextPage, &example.PodList{})).To(Succeed())
		})

	It("reads the current revision exactly after a snapshot window of one second with no writes, and answers 410 for "+
		"an older revision",
		func(ctx SpecContext) {
			if server.Container() == "" {
				Skip("the snapshot window is a parameter of the whole server, so the spec needs the container of the suite")
			}

			store, driver := newStore(ctx, client, server.NewDatabase())
			older := createPod(ctx, store, "a")
			listAll(ctx, store)
			current := createPod(ctx, store, "b")
			listAll(ctx, store)

			snapshotWindow(ctx, 1)

			recorded, ok := driver.times.exact(current)
			Expect(ok).To(BeTrue())
			Eventually(ctx, func() bool {
				_, _, _, err := driver.rangeAt(ctx, podsAt(current), &recorded)

				return isSnapshotTooOld(err)
			}).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(BeTrue())

			list, err := listExact(ctx, store, current)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(list)).To(Equal([]string{"a", "b"}))

			_, err = listExact(ctx, store, older)
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)
		})

	It("gives the revision of an aborted transaction of another process to the next write: the stream has no gap",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newStore(ctx, client, database)
			start := createPod(ctx, store, "first")
			watcher := watchFrom(ctx, store, start)

			session, held := heldWrite(ctx, connect(ctx), database, "/pods/ns/held")
			Expect(held).To(Equal(start + 1))

			done := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				done <- createPod(ctx, store, "waiting")
			}()

			Consistently(done).
				WithTimeout(time.Second).
				ShouldNot(Receive())
			Expect(session.AbortTransaction(ctx)).To(Succeed())
			Eventually(done).Should(Receive(Equal(start + 1)))

			Expect(nextEvent(watcher).Object).To(And(
				HaveField("ObjectMeta.Name", "waiting"),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
			))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())

			entry, _, err := driver.Get(ctx, "/pods/ns/held")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(BeNil())
		})

	It("refuses a value larger than MaxValueSize with the error of a request that is too large, so the handlers try "+
		"again with no managedFields, and creates, replaces and deletes a value of MaxValueSize",
		func(ctx SpecContext) {
			driver := open(ctx, client, server.NewDatabase())

			_, err := driver.Write(ctx, "/pods/ns/large", make([]byte, mvcc.MaxValueSize+1), 0)
			Expect(err).To(MatchError(mvcc.ErrTooLarge))
			Expect(err.Error()).To(Equal("etcdserver: request is too large"))

			created := write(ctx, driver, "/pods/ns/large", make([]byte, mvcc.MaxValueSize), 0)
			updated := write(ctx, driver, "/pods/ns/large", make([]byte, mvcc.MaxValueSize), created)
			write(ctx, driver, "/pods/ns/large", nil, updated)
		})

	It("names the collection and the _id of a corrupt object in the answer to an unsafe delete: the operator finds "+
		"the document there",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newStore(ctx, client, database)
			write(ctx, driver, "/pods/ns/corrupt", []byte("corrupt"), 0)

			deleteOptions := storage.DeleteOptions{ExpectTransformOrDecodeError: true}

			err := store.Delete(ctx, "/pods/ns/corrupt", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil, deleteOptions)
			Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring(
				`the document of the key "/pods/ns/corrupt" (the _id "2f706f64732f6e732f636f7272757074" in the MongoDB `+
					`collection "%s.pods_objects")`,
				database,
			)))

			var stored object

			err = client.Database(database).
				Collection("pods_objects").
				FindOne(ctx, bson.D{{Key: fieldID, Value: "2f706f64732f6e732f636f7272757074"}}).
				Decode(&stored)
			Expect(err).NotTo(HaveOccurred())
			Expect(stored.Value).To(Equal([]byte("corrupt")))
		})

	It("opens a resource in several processes at the same time: one counter", func(ctx SpecContext) {
		database := server.NewDatabase()
		drivers := make([]*Driver, 4)
		errs := make([]error, len(drivers))

		var wg sync.WaitGroup

		for i := range drivers {
			processClient := connect(ctx)

			wg.Go(func() { drivers[i], errs[i] = Open(ctx, processClient, database, "pods", groupOptions) })
		}

		wg.Wait()

		for i, driver := range drivers {
			Expect(errs[i]).NotTo(HaveOccurred())
			DeferCleanup(driver.Close)
		}

		for _, driver := range drivers {
			Expect(driver.Revision(ctx)).To(BeEquivalentTo(1))
		}
	})
})
