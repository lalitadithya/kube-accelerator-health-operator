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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The size of the spec of the boundary of a list and a watch: the writers of other apiservers, and the writes of each
// phase. The phases are before the list, between the list and the watch, and after the start of the watch.
const (
	boundaryWriters = 3
	boundaryWrites  = 30
)

// expectExpired checks that the next event of the watch is the ERROR event Expired (410), and that the watch then
// ends. The reflector of the watch cache then lists again.
func expectExpired(w watch.Interface) {
	GinkgoHelper()

	event := nextEvent(w)
	Expect(event.Type).To(Equal(watch.Error), "%v", event.Object)
	Expect(event.Object).To(And(HaveField("Code", BeEquivalentTo(http.StatusGone)),
		HaveField("Reason", metav1.StatusReasonExpired)))
	Eventually(w.ResultChan()).Should(BeClosed())
}

// streamCursors returns the IDs of the cursors of the change streams on the objects of the database.
func streamCursors(ctx context.Context, database string) bson.A {
	GinkgoHelper()

	cursor, err := server.Admin().Database("admin").Aggregate(ctx, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleCursors", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "ns", Value: database + ".pods" + objectsSuffix},
			{Key: "cursor.cursorId", Value: bson.D{{Key: "$exists", Value: true}}}}}},
	})
	Expect(err).NotTo(HaveOccurred())

	var ops []struct {
		Cursor struct {
			ID int64 `bson:"cursorId"`
		} `bson:"cursor"`
	}
	Expect(cursor.All(ctx, &ops)).To(Succeed())

	ids := bson.A{}
	for _, op := range ops {
		ids = append(ids, op.Cursor.ID)
	}

	return ids
}

// labelPod writes the label of the Pod ns/name with a compare-and-swap, and returns the stored Pod.
func labelPod(ctx context.Context, s *mvcc.Store, name, value string) *example.Pod {
	GinkgoHelper()

	out := &example.Pod{}
	Expect(s.GuaranteedUpdate(ctx, "/pods/ns/"+name, out, false, nil,
		storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			pod.Labels = map[string]string{"step": value}

			return pod, nil
		}), nil)).To(Succeed())

	return out
}

var _ = Describe("The MongoDB driver with a change stream", func() {
	It("sends each write between a list and a watch from the revision of the list once, and misses none, while the "+
		"writers of other apiservers write", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, d := newStore(ctx, client, database)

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
		Expect(s.GetList(ctx, "/pods/", storage.ListOptions{Recursive: true, Predicate: storage.Everything},
			list)).To(Succeed())
		start := revisionOf(list.ResourceVersion)

		// Some writes come between the list and the watch, and more after the start of the watch.
		listed := count()
		Eventually(count).Should(BeNumerically(">=", listed+boundaryWrites))

		w := watchFrom(ctx, s, start)

		watched := count()
		Eventually(count).Should(BeNumerically(">=", watched+boundaryWrites))
		stop.Store(true)
		wg.Wait()

		last, err := d.Revision(ctx)
		Expect(err).NotTo(HaveOccurred())

		names := map[string]bool{}
		for i := range list.Items {
			names[list.Items[i].Name] = true
		}

		for revision := start + 1; revision <= last; revision++ {
			event := nextEvent(w)
			Expect(event.Type).To(Equal(watch.Added))
			Expect(event.Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(revision)))

			pod, ok := event.Object.(*example.Pod)
			Expect(ok).To(BeTrue())
			Expect(names).NotTo(HaveKey(pod.Name), "the list and the watch both have a write")
			names[pod.Name] = true
		}

		Consistently(w.ResultChan()).WithTimeout(time.Second).ShouldNot(Receive())
		Expect(names).To(Equal(created))
	})

	It("sends each type of event with the revision of its write: ADDED, MODIFIED, and DELETED with the last state "+
		"at the revision of the delete", func(ctx SpecContext) {
		s, _ := newStore(ctx, client, server.NewDatabase())
		w := watchFrom(ctx, s, listAll(ctx, s))

		created := &example.Pod{}
		Expect(s.Create(ctx, "/pods/ns/a", &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "a"}},
			created, 0)).To(Succeed())
		updated := labelPod(ctx, s, "a", "updated")

		deleted := &example.Pod{}
		Expect(s.Delete(ctx, "/pods/ns/a", deleted, nil, storage.ValidateAllObjectFunc, nil,
			storage.DeleteOptions{})).To(Succeed())
		Expect(revisionOf(deleted.ResourceVersion)).To(Equal(revisionOf(updated.ResourceVersion) + 1))

		for _, expected := range []struct {
			eventType watch.EventType
			pod       *example.Pod
		}{{watch.Added, created}, {watch.Modified, updated}, {watch.Deleted, deleted}} {
			event := nextEvent(w)
			Expect(event.Type).To(Equal(expected.eventType))
			Expect(event.Object).To(Equal(expected.pod))
		}

		// The delete of the tombstone sends nothing.
		Consistently(w.ResultChan()).WithTimeout(time.Second).ShouldNot(Receive())
	})

	It("sends DELETED, then ADDED, for a delete and a create of the same name", func(ctx SpecContext) {
		s, _ := newStore(ctx, client, server.NewDatabase())
		createPod(ctx, s, "a")
		w := watchFrom(ctx, s, listAll(ctx, s))

		Expect(s.Delete(ctx, "/pods/ns/a", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
			storage.DeleteOptions{})).To(Succeed())
		again := createPod(ctx, s, "a")

		Expect(nextEvent(w)).To(And(HaveField("Type", watch.Deleted),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again-1)))))
		Expect(nextEvent(w)).To(And(HaveField("Type", watch.Added),
			HaveField("Object", HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(again)))))
	})

	DescribeTable("ends the watch with 410 Expired at an error of a getMore of the stream, so that the cache lists "+
		"again", func(ctx SpecContext, data bson.D) {
		s, _ := newStore(ctx, client, server.NewDatabase())
		w := watchFrom(ctx, s, listAll(ctx, s))

		failCommand(ctx, 1, []string{"getMore"}, data)
		expectExpired(w)
	},
		Entry("a lost history: ChangeStreamHistoryLost (286)", bson.D{{Key: "errorCode", Value: 286}}),
		Entry("a fatal error of the stream: ChangeStreamFatalError (280)", bson.D{{Key: "errorCode", Value: 280}}),
		Entry("a closed connection: the client of MongoDB starts the stream again on a new cursor",
			bson.D{{Key: "closeConnection", Value: true}}),
		Entry("a failover: NotWritablePrimary (10107) with the label ResumableChangeStreamError, and the client of "+
			"MongoDB starts the stream again on a new cursor", bson.D{{Key: "errorCode", Value: 10107},
			{Key: "errorLabels", Value: bson.A{"ResumableChangeStreamError"}}}),
	)

	It("ends the watch with 410 Expired when the stream does not open: for example a user with no action "+
		"changeStream (Unauthorized, 13)", func(ctx SpecContext) {
		s, _ := newStore(ctx, client, server.NewDatabase())
		start := listAll(ctx, s)

		failCommand(ctx, 1, []string{"aggregate"}, bson.D{{Key: "errorCode", Value: 13}})
		expectExpired(watchFrom(ctx, s, start))
	})

	It("starts a watch from the revision of a write before the commit of the next write: two clients write in turn, "+
		"and a watch from each write of the first client gets the writes after it", func(ctx SpecContext) {
		database := server.NewDatabase()
		first, _ := newStore(ctx, client, database)
		second, _ := newStore(ctx, connect(ctx), database)

		var revisions []int64
		for i := range 4 {
			revisions = append(revisions, createPod(ctx, first, fmt.Sprintf("first-%d", i)),
				createPod(ctx, second, fmt.Sprintf("second-%d", i)))
		}

		// From the last write to the first, so that no event of an earlier watch gives the time of the revision.
		for i := len(revisions) - 2; i >= 0; i -= 2 {
			w := watchFrom(ctx, first, revisions[i])

			for _, next := range revisions[i+1:] {
				Expect(nextEvent(w).Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(next)))
			}
		}
	})

	It("ends the watch with 410 Expired when the server kills the cursor of the stream", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, _ := newStore(ctx, client, database)
		w := watchFrom(ctx, s, listAll(ctx, s))

		var cursors bson.A

		Eventually(func(g Gomega) {
			cursors = streamCursors(ctx, database)
			g.Expect(cursors).NotTo(BeEmpty())
		}).Should(Succeed())

		Expect(server.Admin().Database(database).RunCommand(ctx, bson.D{
			{Key: "killCursors", Value: "pods" + objectsSuffix}, {Key: "cursors", Value: cursors}}).Err()).To(Succeed())
		expectExpired(w)
	})

	It("ends the watch with 410 Expired at an invalidate: the drop of the collection", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, _ := newStore(ctx, client, database)
		w := watchFrom(ctx, s, listAll(ctx, s))

		Expect(client.Database(database).Collection("pods" + objectsSuffix).Drop(ctx)).To(Succeed())
		expectExpired(w)
	})

	DescribeTable("ends the watch with 410 Expired at a change that the driver does not write",
		func(ctx SpecContext, change func(ctx context.Context, objects *mongo.Collection) error) {
			database := server.NewDatabase()
			s, _ := newStore(ctx, client, database)
			createPod(ctx, s, "a")
			w := watchFrom(ctx, s, listAll(ctx, s))

			Expect(change(ctx, client.Database(database).Collection("pods"+objectsSuffix))).To(Succeed())
			expectExpired(w)
		},
		Entry("an update that is not a replace", func(ctx context.Context, objects *mongo.Collection) error {
			_, err := objects.UpdateOne(ctx, bson.D{{Key: fieldID, Value: encodeKey("/pods/ns/a")}},
				bson.D{{Key: "$set", Value: bson.D{{Key: "other", Value: true}}}})

			return err
		}),
		Entry("a delete with no tombstone", func(ctx context.Context, objects *mongo.Collection) error {
			_, err := objects.DeleteOne(ctx, bson.D{{Key: fieldID, Value: encodeKey("/pods/ns/a")}})

			return err
		}),
	)

	It("ends a watch from a revision with no known cluster time with 410 Expired: a new driver, as after a restart, "+
		"knows none until it lists", func(ctx SpecContext) {
		database := server.NewDatabase()
		s, _ := newStore(ctx, client, database)
		start := createPod(ctx, s, "a")

		restarted, _ := newStore(ctx, client, database)
		expectExpired(watchFrom(ctx, restarted, start))

		w := watchFrom(ctx, restarted, listAll(ctx, restarted))
		created := createPod(ctx, s, "b")
		Expect(nextEvent(w).Object).To(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(created)))
	})
})
