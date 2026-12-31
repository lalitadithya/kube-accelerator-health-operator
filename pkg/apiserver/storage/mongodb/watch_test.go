package mongodb

import (
	"fmt"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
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

})
