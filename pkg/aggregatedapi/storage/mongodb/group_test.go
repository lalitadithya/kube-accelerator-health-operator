package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/groupcommit"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// The waits of the specs of the groups.
const (
	// queuedWait is the wait after the start of the write that holds the committer: its group then runs.
	queuedWait = 300 * time.Millisecond

	// orderWait is the wait between the starts of two writes, so that they enter the queue in this order.
	orderWait = 100 * time.Millisecond
)

// pastDeadline is a context whose deadline passed before its timer ended it, as on a busy host.
type pastDeadline struct {
	context.Context
}

// Deadline returns a deadline that passed.
func (pastDeadline) Deadline() (time.Time, bool) {
	return time.Now().Add(-time.Millisecond), true
}

// writeResult is the result of a write of a spec.
type writeResult struct {
	// revision is the revision of the write.
	revision int64

	// err is the error of the write.
	err error

	// ended is the time at which the write returned.
	ended time.Time
}

// startWrite starts a write of value at key through the driver, waits orderWait, and returns the channel of its result.
func startWrite(ctx context.Context, driver *Driver, key string, value []byte, expected int64) <-chan writeResult {
	GinkgoHelper()

	result := make(chan writeResult, 1)

	go func() {
		revision, err := driver.Write(ctx, key, value, expected)
		result <- writeResult{
			revision: revision,
			err:      err,
			ended:    time.Now(),
		}
	}()

	Consistently(result).
		WithTimeout(orderWait).
		ShouldNot(Receive())

	return result
}

// receive returns the result of a write that startWrite started.
func receive(result <-chan writeResult) writeResult {
	GinkgoHelper()

	var received writeResult

	Eventually(result).Should(Receive(&received))

	return received
}

// podValue returns the stored value of the Pod ns/name.
func podValue(name string) []byte {
	GinkgoHelper()

	value, err := runtime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}})
	Expect(err).NotTo(HaveOccurred())

	return value
}

// openWith opens the driver of the resource pods in database on mongoClient with the options, until the spec ends.
func openWith(ctx context.Context, mongoClient *mongo.Client, database string, options groupcommit.Options) *Driver {
	GinkgoHelper()

	driver, err := Open(ctx, mongoClient, database, "pods", options, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// holdInTransaction updates the document of filter in collection of database in a transaction that waits for release.
func holdInTransaction(ctx context.Context, database, collection string, filter bson.D) (release func()) {
	GinkgoHelper()

	session, err := server.Admin().StartSession()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(session.EndSession, context.Background())

	held := bson.D{{Key: "$set", Value: bson.D{{Key: "held", Value: true}}}}

	Expect(session.StartTransaction(transactionOptions)).To(Succeed())

	_, err = server.Admin().
		Database(database).
		Collection(collection).
		UpdateOne(mongo.NewSessionContext(ctx, session), filter, held)
	Expect(err).NotTo(HaveOccurred(), "the transaction of the hold")

	return func() { Expect(session.AbortTransaction(context.Background())).To(Succeed()) }
}

// holdCounter holds the counter of the revisions of the Pods of database until the release.
func holdCounter(ctx context.Context, database string) (release func()) {
	GinkgoHelper()

	return holdInTransaction(ctx, database, "pods"+sharedtypes.MetaSuffix, counterFilter)
}

// objectEvents opens a change stream of the documents of the Pods of database, until the spec ends.
func objectEvents(ctx context.Context, database string) *mongo.ChangeStream {
	GinkgoHelper()

	stream, err := client.Database(database).Collection("pods"+sharedtypes.ObjectsSuffix).Watch(ctx, mongo.Pipeline{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(stream.Close, context.Background())

	return stream
}

// commitTimes returns the cluster time of each of the next count revisions of the stream: one commit has one time.
func commitTimes(ctx context.Context, stream *mongo.ChangeStream, count int) map[int64]bson.Timestamp {
	GinkgoHelper()

	times := map[int64]bson.Timestamp{}

	for len(times) < count {
		Expect(stream.Next(ctx)).To(BeTrue(), "the change stream ended: %v", stream.Err())

		var decoded change
		Expect(stream.Decode(&decoded)).To(Succeed())

		if decoded.FullDocument != nil {
			times[decoded.FullDocument.Rev] = decoded.ClusterTime
		}
	}

	return times
}

var _ = Describe("The groups of writes of the MongoDB driver", func() {
	It("commits the writes that wait for a group in one transaction: consecutive revisions in queue order, and a "+
		"conflict for a create of a stored key",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := open(ctx, client, database)
			write(ctx, driver, "/pods/ns/taken", []byte("taken"), 0)
			events := objectEvents(ctx, database)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			first := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			refused := startWrite(ctx, driver, "/pods/ns/taken", []byte("again"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", []byte("b"), 0)
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())
			Expect(receive(first).revision).To(Equal(blocked.revision + 1))
			Expect(receive(refused).err).To(MatchError(sharederrors.ErrConflict))
			Expect(receive(second).revision).To(Equal(blocked.revision + 2))

			times := commitTimes(ctx, events, 3)
			Expect(times[blocked.revision+1]).To(Equal(times[blocked.revision+2]), "the group has one commit")
			Expect(times[blocked.revision]).NotTo(Equal(times[blocked.revision+1]))
		})

	It("checks each write against the earlier writes of its group: a delete and a create of one key pass in one "+
		"commit, and a second update of a key gets a conflict",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := open(ctx, client, database)
			recreated := write(ctx, driver, "/pods/ns/recreated", []byte("old"), 0)
			updated := write(ctx, driver, "/pods/ns/updated", []byte("old"), 0)
			events := objectEvents(ctx, database)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			deleted := startWrite(ctx, driver, "/pods/ns/recreated", nil, recreated)
			created := startWrite(ctx, driver, "/pods/ns/recreated", []byte("new"), 0)
			firstUpdate := startWrite(ctx, driver, "/pods/ns/updated", []byte("first"), updated)
			secondUpdate := startWrite(ctx, driver, "/pods/ns/updated", []byte("second"), updated)
			release()

			blocked := receive(blocker)
			Expect(receive(deleted).revision).To(Equal(blocked.revision + 1))
			Expect(receive(created).revision).To(Equal(blocked.revision + 2))
			Expect(receive(firstUpdate).revision).To(Equal(blocked.revision + 3))
			Expect(receive(secondUpdate).err).To(MatchError(sharederrors.ErrConflict))

			entry, _, err := driver.Get(ctx, "/pods/ns/recreated")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(And(
				HaveField("Value", []byte("new")),
				HaveField("ModRevision", blocked.revision+2),
			))

			times := commitTimes(ctx, events, 4)
			Expect(times[blocked.revision+1]).To(Equal(times[blocked.revision+2]), "the group has one commit")
			Expect(times[blocked.revision+1]).To(Equal(times[blocked.revision+3]), "the group has one commit")
		})

	It("gives each write of a failed group the error of the group, and the next revision to the next write",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := open(ctx, client, database)
			stored := write(ctx, driver, "/pods/ns/blocker", []byte("old"), 0)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("new"), stored)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			first := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", []byte("b"), 0)
			failCommand(ctx, 1, []string{"insert"}, bson.D{{Key: "errorCode", Value: codeBadValue}})
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())

			for _, failed := range []<-chan writeResult{first, second} {
				Expect(receive(failed).err).To(MatchError(ContainSubstring("Failing command via 'failCommand'")))
			}

			Expect(write(ctx, driver, "/pods/ns/c", []byte("c"), 0)).To(Equal(blocked.revision + 1))
		})

	It("gives each write of a group with no known result of its commit the error at the deadline of the group, and the "+
		"commit can have run",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := openWith(ctx, targetClient(ctx), database, groupcommit.Options{
				MaxWrites: groupcommit.DefaultMaxWrites,
				MaxBytes:  groupcommit.DefaultMaxBytes,
				Timeout:   lostGroupTimeout,
			})

			writeConcernError := bson.D{
				{Key: "code", Value: codeWriteConcernFailed},
				{Key: "codeName", Value: "WriteConcernFailed"},
				{Key: "errmsg", Value: "the commit ran"},
				{Key: "errInfo", Value: bson.D{{Key: "wtimeout", Value: true}}},
			}
			data := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: 100},
				{Key: "writeConcernError", Value: writeConcernError},
			}
			Expect(server.FailCommand(ctx, 0, []string{"commitTransaction"}, data)).To(Succeed())
			DeferCleanup(server.FailCommandOff)

			blockerCtx, cancel := context.WithTimeout(ctx, time.Second)
			DeferCleanup(cancel)

			blocker := startWrite(blockerCtx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			first := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", []byte("b"), 0)

			Expect(receive(blocker).err).To(HaveOccurred())

			lostFirst := receive(first)
			lostSecond := receive(second)

			for _, lost := range []writeResult{lostFirst, lostSecond} {
				Expect(lost.err).To(HaveOccurred())
				Expect(errors.Is(lost.err, sharederrors.ErrConflict)).To(BeFalse())
			}

			Expect(lostSecond.ended.Sub(lostFirst.ended)).To(BeNumerically("<", time.Second), "one group ends both")
			Expect(server.FailCommandOff(ctx)).To(Succeed())

			firstEntry, _, err := driver.Get(ctx, "/pods/ns/a")
			Expect(err).NotTo(HaveOccurred())
			secondEntry, _, err := driver.Get(ctx, "/pods/ns/b")
			Expect(err).NotTo(HaveOccurred())
			Expect(secondEntry.ModRevision).To(Equal(firstEntry.ModRevision+1), "the commit of the group ran")
		})

	It("commits the queued writes within the shutdown delay, then refuses each queued write and each new write with a "+
		"retryable 503, and ends the group in flight",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			shutdown := make(chan struct{})
			driver := openWith(ctx, client, database, groupcommit.Options{
				MaxWrites:     groupcommit.DefaultMaxWrites,
				MaxBytes:      groupcommit.DefaultMaxBytes,
				Timeout:       clientTimeout,
				Shutdown:      shutdown,
				ShutdownDelay: shutdownDelay,
			})

			close(shutdown)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			queued := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			release()

			blocked := receive(blocker)
			Expect(receive(queued).revision).To(Equal(blocked.revision+1), "the delay commits the queue")

			release = holdCounter(ctx, database)
			inFlight := startWrite(ctx, driver, "/pods/ns/b", []byte("b"), 0)
			Consistently(inFlight).WithTimeout(queuedWait).ShouldNot(Receive())

			refused := startWrite(ctx, driver, "/pods/ns/c", []byte("c"), 0)
			stopped := receive(refused)
			Expect(stopped.err).To(MatchError(groupcommit.ErrStopping))
			Expect(apierrors.IsServiceUnavailable(stopped.err)).To(BeTrue())

			_, err := driver.Write(ctx, "/pods/ns/d", []byte("d"), 0)
			Expect(err).To(MatchError(groupcommit.ErrStopping))

			release()
			Expect(receive(inFlight).revision).To(Equal(blocked.revision+2), "the group in flight ends")
		})

	It("takes at most MaxWrites writes and MaxBytes bytes of values into a group, and always its first write",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := openWith(ctx, client, database, groupcommit.Options{
				MaxWrites: 2,
				MaxBytes:  capBytes,
				Timeout:   clientTimeout,
			})
			events := objectEvents(ctx, database)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			small := []byte(strings.Repeat("s", capBytes/4))
			large := []byte(strings.Repeat("l", capBytes*3/4))
			oversized := []byte(strings.Repeat("o", capBytes*2))

			var results []<-chan writeResult
			for _, name := range []string{"small-1", "small-2", "large-1", "large-2", "oversized"} {
				value := small

				switch {
				case strings.HasPrefix(name, "large"):
					value = large
				case name == "oversized":
					value = oversized
				}

				results = append(results, startWrite(ctx, driver, "/pods/ns/"+name, value, 0))
			}

			release()

			blocked := receive(blocker)
			for _, result := range results {
				Expect(receive(result).err).NotTo(HaveOccurred())
			}

			times := commitTimes(ctx, events, 6)
			Expect(times[blocked.revision+1]).To(Equal(times[blocked.revision+2]), "two writes of a group")
			Expect(times[blocked.revision+2]).NotTo(Equal(times[blocked.revision+3]), "MaxWrites ends the group")
			Expect(times[blocked.revision+3]).NotTo(Equal(times[blocked.revision+4]), "MaxBytes ends the group")
		})

	It("ends a group at the earliest deadline of its writes, with the error for each write",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := open(ctx, client, database)
			stored := write(ctx, driver, "/pods/ns/held", []byte("old"), 0)

			releaseDocument := holdInTransaction(ctx, database, "pods"+sharedtypes.ObjectsSuffix, bson.D{
				{Key: sharedtypes.MongoDBIDField, Value: encodeKey("/pods/ns/held")},
			})
			releaseCounter := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			shortCtx, cancel := context.WithTimeout(ctx, shortDeadline)
			DeferCleanup(cancel)

			patient := startWrite(ctx, driver, "/pods/ns/held", []byte("new"), stored)
			hurried := startWrite(shortCtx, driver, "/pods/ns/short", []byte("short"), 0)
			started := time.Now()
			releaseCounter()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())

			failedPatient := receive(patient)
			Expect(failedPatient.err).To(HaveOccurred())
			Expect(failedPatient.ended.Sub(started)).To(BeNumerically("<", clientTimeout/2), "the group ends early")
			Expect(receive(hurried).err).To(HaveOccurred())

			releaseDocument()
			Expect(write(ctx, driver, "/pods/ns/next", []byte("next"), 0)).To(Equal(blocked.revision + 1))
		})

	It("leaves out of its group a write whose deadline passed before the timer of its context ended it, and commits "+
		"the other writes",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := open(ctx, client, database)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", []byte("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			timerCtx, cancel := context.WithTimeout(ctx, lateTimer)
			DeferCleanup(cancel)

			late := startWrite(pastDeadline{Context: timerCtx}, driver, "/pods/ns/late", []byte("late"), 0)
			onTime := startWrite(ctx, driver, "/pods/ns/on-time", []byte("on-time"), 0)
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())
			committed := receive(onTime)
			Expect(committed.err).NotTo(HaveOccurred(), "the write with time left commits")
			Expect(committed.revision).To(Equal(blocked.revision + 1))
			Expect(receive(late).err).To(MatchError(context.DeadlineExceeded))
		})

	It("answers 410 to an exact read at a revision inside a group, which no snapshot holds, and reads the last "+
		"revision of the group",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			store, driver := newStore(ctx, client, database)
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)

			release := holdCounter(ctx, database)
			blocker := startWrite(ctx, driver, "/pods/ns/blocker", podValue("blocker"), 0)
			Consistently(blocker).WithTimeout(queuedWait).ShouldNot(Receive())

			first := startWrite(ctx, driver, "/pods/ns/a", podValue("a"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", podValue("b"), 0)
			release()

			Expect(receive(blocker).err).NotTo(HaveOccurred())
			inside := receive(first).revision
			last := receive(second).revision

			for range 3 {
				nextEvent(watcher)
			}

			_, err := listExact(ctx, store, inside)
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

			list, err := listExact(ctx, store, last)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(list)).To(Equal([]string{"a", "b", "blocker", "start"}))
		})
})

// The values of the specs of the groups.
const (
	// codeBadValue is BadValue, an error of a fail point with no label: the transaction does not run again.
	codeBadValue = 2

	// lostGroupTimeout is the timeout of the writes of the spec of the group with no known result of its commit.
	lostGroupTimeout = 3 * time.Second

	// shutdownDelay is the shutdown delay of the spec of the shutdown.
	shutdownDelay = 2 * time.Second

	// capBytes is MaxBytes of the spec of the caps.
	capBytes = 1000

	// shortDeadline is the deadline of the write that ends its group in the spec of the deadline.
	shortDeadline = 1500 * time.Millisecond

	// lateTimer is the time after which the timer ends the context of the write of the spec of a passed deadline.
	lateTimer = 2 * time.Second
)
