package mongodb

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
)

// The size of the spec of the boundary of a list and a watch.
const (
	// boundaryWriters is the number of the writers of other apiservers.
	boundaryWriters = 3

	// boundaryWrites is the number of the writes before the list, before the watch, and after the start of the watch.
	boundaryWrites = 30
)

// The errors of the fail points of the watch specs.
const (
	// codeNotWritablePrimary is NotWritablePrimary, the error of a member that is no longer the primary.
	codeNotWritablePrimary = 10107

	// codeChangeStreamHistoryLost is ChangeStreamHistoryLost: the oplog no longer holds the resume point of a stream.
	codeChangeStreamHistoryLost = 286
)

// expectExpired checks that the next event of the watch is the ERROR event Expired (410), and that the watch ends.
func expectExpired(watcher watch.Interface) {
	GinkgoHelper()

	event := nextEvent(watcher)
	Expect(event.Type).To(Equal(watch.Error), "%v", event.Object)
	Expect(event.Object).To(And(
		HaveField("Code", BeEquivalentTo(http.StatusGone)),
		HaveField("Reason", metav1.StatusReasonExpired),
	))
	Eventually(watcher.ResultChan()).Should(BeClosed())
}

var _ = Describe("The MongoDB driver with a change stream", func() {
	It("sends each write between a list and a watch from the revision of the list once, and misses none, while the "+
		"writers of other apiservers write",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newStore(ctx, client, database)

			var (
				mu      sync.Mutex
				created = map[string]bool{}
				stop    atomic.Bool
				wg      sync.WaitGroup
			)

			count := func() int {
				mu.Lock()
				defer mu.Unlock()

				return len(created)
			}

			for i := range boundaryWriters {
				writer, _ := newStore(ctx, connect(ctx), database)

				wg.Go(func() {
					defer GinkgoRecover()

					for j := 0; !stop.Load(); j++ {
						name := fmt.Sprintf("w%d-%04d", i, j)
						createPod(ctx, writer, name)

						mu.Lock()
						created[name] = true
						mu.Unlock()
					}
				})
			}

			Eventually(count).Should(BeNumerically(">=", boundaryWrites))

			list := &example.PodList{}
			listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
			Expect(store.GetList(ctx, "/pods/", listOptions, list)).To(Succeed())
			start := revisionOf(list.ResourceVersion)

			listed := count()
			Eventually(count).Should(BeNumerically(">=", listed+boundaryWrites))

			watcher := watchFrom(ctx, store, start)

			watched := count()
			Eventually(count).Should(BeNumerically(">=", watched+boundaryWrites))
			stop.Store(true)
			wg.Wait()

			last, err := driver.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())

			names := map[string]bool{}
			for i := range list.Items {
				names[list.Items[i].Name] = true
			}

			for revision := start + 1; revision <= last; revision++ {
				event := nextEvent(watcher)
				Expect(event.Type).To(Equal(watch.Added))
				Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(revision)))

				pod, ok := event.Object.(*example.Pod)
				Expect(ok).To(BeTrue())
				Expect(names).NotTo(HaveKey(pod.Name), "the list and the watch both have a write")
				names[pod.Name] = true
			}

			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())
			Expect(names).To(Equal(created))
		})

	It("starts the watch of another apiserver from the revision of a list: a driver with no cluster time of that "+
		"revision in its memory takes the time from the slots",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newStore(ctx, client, database)
			start := listAll(ctx, store)
			created := []int64{createPod(ctx, store, "a"), createPod(ctx, store, "b")}
			recordNow(driver)

			other, _ := newStore(ctx, connect(ctx), database)
			watcher := watchFrom(ctx, other, start)

			for _, revision := range created {
				event := nextEvent(watcher)
				Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
				Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(revision)))
			}
		})

	It("keeps a watch when the client of MongoDB starts the stream again on a new cursor after a failover, and the "+
		"cursor sends the next revision",
		func(ctx SpecContext) {
			store, _ := newStore(ctx, client, server.NewDatabase())
			watcher := watchFrom(ctx, store, createPod(ctx, store, "a"))

			failCommand(ctx, 1, []string{"getMore"}, bson.D{
				{Key: "errorCode", Value: codeNotWritablePrimary},
				{Key: "errorLabels", Value: bson.A{"ResumableChangeStreamError"}},
			})
			next := createPod(ctx, store, "b")

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(next)))
		},
	)

	It("sends DELETED, then ADDED, for a delete and a create of the same name", func(ctx SpecContext) {
		store, _ := newStore(ctx, client, server.NewDatabase())
		createPod(ctx, store, "a")
		watcher := watchFrom(ctx, store, listAll(ctx, store))

		err := store.Delete(
			ctx,
			"/pods/ns/a",
			&example.Pod{},
			nil,
			storage.ValidateAllObjectFunc,
			nil,
			storage.DeleteOptions{},
		)
		Expect(err).NotTo(HaveOccurred())

		again := createPod(ctx, store, "a")

		Expect(nextEvent(watcher)).To(And(
			HaveField("Type", watch.Deleted),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again-1))),
		))
		Expect(nextEvent(watcher)).To(And(
			HaveField("Type", watch.Added),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again))),
		))
	})

	It("ends the watch with 410 Expired when a getMore of the stream finds its history lost: "+
		"ChangeStreamHistoryLost (286), so that the cache lists again",
		func(ctx SpecContext) {
			store, _ := newStore(ctx, client, server.NewDatabase())
			watcher := watchFrom(ctx, store, listAll(ctx, store))

			failCommand(ctx, 1, []string{"getMore"}, bson.D{{Key: "errorCode", Value: codeChangeStreamHistoryLost}})
			expectExpired(watcher)
		},
	)

	It("ends the watch with 410 Expired when the stream does not open: for example a user with no action "+
		"changeStream (Unauthorized, 13)",
		func(ctx SpecContext) {
			store, _ := newStore(ctx, client, server.NewDatabase())
			start := listAll(ctx, store)

			failCommand(ctx, 1, []string{"aggregate"}, bson.D{{Key: "errorCode", Value: 13}})
			expectExpired(watchFrom(ctx, store, start))
		})

	DescribeTable("ends the watch with 410 Expired at a change that the driver does not write",
		func(ctx SpecContext, foreignChange func(ctx context.Context, objects *mongo.Collection) error) {
			database := server.NewDatabase()
			store, _ := newStore(ctx, client, database)
			createPod(ctx, store, "a")
			watcher := watchFrom(ctx, store, listAll(ctx, store))

			objects := client.Database(database).Collection("pods" + objectsSuffix)
			Expect(foreignChange(ctx, objects)).To(Succeed())
			expectExpired(watcher)
		},
		Entry("an update that is not a replace", func(ctx context.Context, objects *mongo.Collection) error {
			filter := bson.D{{Key: fieldID, Value: encodeKey("/pods/ns/a")}}
			update := bson.D{{Key: "$set", Value: bson.D{{Key: "other", Value: true}}}}

			_, err := objects.UpdateOne(ctx, filter, update)
			if err != nil {
				return fmt.Errorf("failed to update the document: %w", err)
			}

			return nil
		}),
		Entry("a delete with no tombstone", func(ctx context.Context, objects *mongo.Collection) error {
			_, err := objects.DeleteOne(ctx, bson.D{{Key: fieldID, Value: encodeKey("/pods/ns/a")}})
			if err != nil {
				return fmt.Errorf("failed to delete the document: %w", err)
			}

			return nil
		}),
	)
})
