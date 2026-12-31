package mongodb

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// historyRetention is the retention of the history of the specs: four weeks.
const historyRetention = 4 * 7 * 24 * time.Hour

// insertedAt is the time of the clock of the history of the specs.
var insertedAt = time.Date(2026, time.December, 24, 12, 0, 0, 0, time.UTC)

// historyPods is the resource of the history of the specs: the example Pods, as entries of a history.
var historyPods = schema.GroupResource{Resource: "pods"}

// openHistory opens the driver of the history of the Pods in database with the retention and the clock.
func openHistory(
	ctx context.Context,
	database string,
	retention time.Duration,
	historyClock clock.PassiveClock,
) *Driver {
	GinkgoHelper()

	history := History{
		Retention: retention,
		Clock:     historyClock,
	}

	driver, err := OpenHistory(ctx, client, database, historyPods.Resource, groupOptions, nil, history)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// newHistoryStore returns a store of the example Pods on a new driver of the history in database, until the spec ends.
func newHistoryStore(ctx context.Context, database string) (*mvcc.Store, *Driver) {
	GinkgoHelper()

	driver := openHistory(ctx, database, historyRetention, testingclock.NewFakePassiveClock(insertedAt))

	store, err := mvcc.New(driver, mvcc.Config{
		Codec:          codec,
		ResourcePrefix: "/pods/",
		GroupResource:  historyPods,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(store.Close)

	return store, driver
}

// ttlIndexOf returns the TTL index of the entries of the driver.
func ttlIndexOf(ctx context.Context, driver *Driver) bson.M {
	GinkgoHelper()

	cursor, err := driver.objects.Indexes().List(ctx)
	Expect(err).NotTo(HaveOccurred())

	var indexes []bson.M

	Expect(cursor.All(ctx, &indexes)).To(Succeed())

	for _, index := range indexes {
		if index["name"] == ttlIndex {
			return index
		}
	}

	Fail("the collection of the entries has no TTL index")

	return nil
}

var _ = Describe("The history in the MongoDB driver", func() {
	It("has a TTL index of the retention on the time of the insert of each entry, and takes a new retention at the "+
		"next start",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newHistoryStore(ctx, database)

			Expect(ttlIndexOf(ctx, driver)).To(And(
				HaveKeyWithValue("key", Equal(bson.D{{Key: fieldCreatedAt, Value: int32(1)}})),
				HaveKeyWithValue("expireAfterSeconds", BeEquivalentTo(historyRetention.Seconds())),
			))

			createPod(ctx, store, "report")

			var stored insertTime

			err := driver.objects.
				FindOne(ctx, bson.D{{Key: sharedtypes.MongoDBIDField, Value: encodeKey("/pods/ns/report")}}).
				Decode(&stored)
			Expect(err).NotTo(HaveOccurred())
			Expect(stored.CreatedAt).To(BeTemporally("==", insertedAt))

			shorterRetention := 2 * 24 * time.Hour
			restarted := openHistory(ctx, database, shorterRetention, testingclock.NewFakePassiveClock(insertedAt))
			Expect(ttlIndexOf(ctx, restarted)).To(
				HaveKeyWithValue("expireAfterSeconds", BeEquivalentTo(shorterRetention.Seconds())),
			)
		},
	)

	It("reads a page at an older revision on another replica from the kept entries, after the slots of its time went",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			writer := openHistory(ctx, database, historyRetention, testingclock.NewFakePassiveClock(insertedAt))
			writer.shared = 2

			first := write(ctx, writer, "/pods/ns/a", []byte("a"), 0)
			older := write(ctx, writer, "/pods/ns/b", []byte("b"), 0)

			for _, key := range []string{"/pods/ns/c", "/pods/ns/d", "/pods/ns/e"} {
				write(ctx, writer, key, []byte("c"), 0)
			}

			recordNow(writer)

			otherReplica := openHistory(ctx, database, historyRetention, testingclock.NewFakePassiveClock(insertedAt))
			page, err := otherReplica.Range(ctx, podsAt(older))
			Expect(err).NotTo(HaveOccurred())
			Expect(page.Revision).To(Equal(older))
			Expect(page.Entries).To(HaveExactElements(
				HaveField("ModRevision", first),
				HaveField("ModRevision", older),
			))
		},
	)

	It("keeps a watch and sends no event when the TTL index deletes an entry, and a list no longer has the entry",
		func(ctx SpecContext) {
			store, driver := newHistoryStore(ctx, server.NewDatabase())
			start := createPod(ctx, store, "expired")
			watcher := watchFrom(ctx, store, start)

			_, err := driver.objects.DeleteOne(
				ctx,
				bson.D{{Key: sharedtypes.MongoDBIDField, Value: encodeKey("/pods/ns/expired")}},
			)
			Expect(err).NotTo(HaveOccurred())

			createPod(ctx, store, "kept")

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.Name", "kept"))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())

			list := &example.PodList{}
			listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
			Expect(store.GetList(ctx, "/pods/", listOptions, list)).To(Succeed())
			Expect(list.Items).To(ConsistOf(HaveField("ObjectMeta.Name", "kept")))
		},
	)
})
