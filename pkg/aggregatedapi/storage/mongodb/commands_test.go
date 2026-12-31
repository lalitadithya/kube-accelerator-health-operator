package mongodb

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// commandLog records the names of the commands that a client sends to MongoDB.
type commandLog struct {
	// mu guards names.
	mu sync.Mutex

	// names are the names of the commands since the last take.
	names []string
}

// ignoredCommands are the commands of the server monitor, of the sessions and of the change streams.
var ignoredCommands = []string{"hello", "isMaster", "ping", "endSessions", "aggregate", "getMore", "killCursors"}

// started records the name of a command, unless it is in ignoredCommands.
func (l *commandLog) started(_ context.Context, startedEvent *event.CommandStartedEvent) {
	if slices.Contains(ignoredCommands, startedEvent.CommandName) {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.names = append(l.names, startedEvent.CommandName)
}

// monitor returns the command monitor of the log, with the commit monitor of Connect.
func (l *commandLog) monitor() *event.CommandMonitor {
	return commitMonitor(&event.CommandMonitor{Started: l.started})
}

// foundFields records the fields of each document that a find of the entries returns in its first batch.
type foundFields struct {
	// mu guards documents.
	mu sync.Mutex

	// documents are the field names of each document since the last take.
	documents [][]string
}

// succeeded records the field names of the documents of the reply of a find of the entries.
func (f *foundFields) succeeded(_ context.Context, succeededEvent *event.CommandSucceededEvent) {
	if succeededEvent.CommandName != "find" {
		return
	}

	namespace, _ := succeededEvent.Reply.Lookup("cursor", "ns").StringValueOK()
	batch, _ := succeededEvent.Reply.Lookup("cursor", "firstBatch").ArrayOK()

	values, err := batch.Values()

	findOfEntries := err == nil && strings.HasSuffix(namespace, sharedtypes.ObjectsSuffix)
	if !findOfEntries {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, value := range values {
		document, _ := value.DocumentOK()

		elements, err := document.Elements()
		if err != nil {
			return
		}

		fields := make([]string, 0, len(elements))
		for _, element := range elements {
			fields = append(fields, element.Key())
		}

		f.documents = append(f.documents, fields)
	}
}

// take returns the field names of the documents since the last take, and clears them.
func (f *foundFields) take() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()

	documents := f.documents
	f.documents = nil

	return documents
}

// pendingOf returns a copy of the pending slots of driver, with no assertion under pendingMu, which would block Close.
func pendingOf(driver *Driver) []slotTime {
	driver.pendingMu.Lock()
	defer driver.pendingMu.Unlock()

	return slices.Clone(driver.pending)
}

// recordNow waits for the record of the slots in flight, and records the pending slots of driver, as Close does.
func recordNow(driver *Driver) {
	GinkgoHelper()

	Expect(driver.recordPending()).To(BeTrue(), "the record of the pending slots")
}

// counterOf returns each field of the document of the counter of the Pods of database.
func counterOf(ctx context.Context, database string) bson.M {
	GinkgoHelper()

	var counter bson.M

	err := server.Admin().
		Database(database).
		Collection("pods"+sharedtypes.MetaSuffix).
		FindOne(ctx, counterFilter).
		Decode(&counter)
	Expect(err).NotTo(HaveOccurred())

	return counter
}

// abortedTransactions returns the number of the transactions that the MongoDB of the suite aborted since its start.
func abortedTransactions(ctx context.Context) int64 {
	GinkgoHelper()

	var status struct {
		Transactions struct {
			TotalAborted int64 `bson:"totalAborted"`
		} `bson:"transactions"`
	}

	err := server.Admin().
		Database("admin").
		RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).
		Decode(&status)
	Expect(err).NotTo(HaveOccurred())

	return status.Transactions.TotalAborted
}

// currentTime returns a cluster time of the state of exactly the current revision of driver, from a new snapshot.
func currentTime(ctx context.Context, driver *Driver) bson.Timestamp {
	GinkgoHelper()

	at, err := driver.snapshot(ctx, nil, func(ctx context.Context) error {
		_, err := readCounter(ctx, driver.meta)

		return err
	})
	Expect(err).NotTo(HaveOccurred())

	return at
}

// runningIncrements returns the number of the increments of the counter that the client targetApp runs now.
func runningIncrements(ctx context.Context) func() int {
	return func() int {
		GinkgoHelper()

		var operations struct {
			InProgress []bson.Raw `bson:"inprog"`
		}

		increments := bson.D{
			{Key: "currentOp", Value: true},
			{Key: "appName", Value: targetApp},
			{Key: "command.findAndModify", Value: bson.D{{Key: "$exists", Value: true}}},
		}

		err := server.Admin().
			Database("admin").
			RunCommand(ctx, increments).
			Decode(&operations)
		Expect(err).NotTo(HaveOccurred())

		return len(operations.InProgress)
	}
}

// take returns the commands since the last take, and clears the log.
func (l *commandLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	names := l.names
	l.names = nil

	return names
}

// monitoredClient returns a client with the options of Connect and a command log, until the end of the spec.
func monitoredClient(ctx context.Context) (*mongo.Client, *commandLog) {
	GinkgoHelper()

	log := &commandLog{}

	return clientWithMonitor(ctx, log.monitor()), log
}

// clientWithMonitor returns a client with the options of Connect and the command monitor, until the end of the spec.
func clientWithMonitor(ctx context.Context, monitor *event.CommandMonitor) *mongo.Client {
	GinkgoHelper()

	clientOptions := options.Client().
		ApplyURI(server.URI).
		SetAppName(sharedtypes.DatabaseClientName).
		SetTimeout(clientTimeout).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).
		SetMonitor(monitor)

	monitored, err := mongo.Connect(clientOptions)
	Expect(err).NotTo(HaveOccurred())
	Expect(monitored.Ping(ctx, readpref.Primary())).To(Succeed())
	DeferCleanup(func() { Expect(Disconnect(monitored)).To(Succeed()) })

	return monitored
}

// slotOf returns the slot of revision in the document of the slots, and reports whether the slot holds revision.
func slotOf(ctx context.Context, driver *Driver, revision int64) (bson.Timestamp, bool) {
	GinkgoHelper()

	at, ok, err := driver.sharedTimeOf(ctx, revision)
	Expect(err).NotTo(HaveOccurred())

	return at, ok
}

var _ = Describe("The commands of a get of the MongoDB driver", func() {
	It("reads the current revision and the entry of a key with one command, also for a key with no entry",
		func(ctx SpecContext) {
			var reads atomic.Int32

			countReads := func(_ context.Context, startedEvent *event.CommandStartedEvent) {
				if startedEvent.CommandName == "find" || startedEvent.CommandName == "aggregate" {
					reads.Add(1)
				}
			}

			monitored := clientWithMonitor(ctx, &event.CommandMonitor{Started: countReads})
			driver := open(ctx, monitored, server.NewDatabase())
			revision := write(ctx, driver, "/pods/ns/a", []byte("a"), 0)

			reads.Store(0)
			entry, current, err := driver.Get(ctx, "/pods/ns/a")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(Equal(&mvcc.Entry{
				Key:         "/pods/ns/a",
				Value:       []byte("a"),
				ModRevision: revision,
			}))
			Expect(current).To(Equal(revision))
			Expect(reads.Load()).To(BeEquivalentTo(1))

			reads.Store(0)
			absent, current, err := driver.Get(ctx, "/pods/ns/b")
			Expect(err).NotTo(HaveOccurred())
			Expect(absent).To(BeNil())
			Expect(current).To(Equal(revision))
			Expect(reads.Load()).To(BeEquivalentTo(1))
		},
	)
})

var _ = Describe("The commands of a write of the MongoDB driver", func() {
	It("records the slots of each write after its commit with one update of the document of the slots, keeps them "+
		"out of the document of the counter, and serves an older revision on another process from them",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			monitored, log := monitoredClient(ctx)
			driver := open(ctx, monitored, database)

			log.take()
			first := write(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			recordNow(driver)
			Expect(updates(log.take())).To(Equal(1), "the record of the slots of the write")
			Expect(pendingOf(driver)).To(BeEmpty())

			at, ok := slotOf(ctx, driver, first)
			Expect(ok).To(BeTrue())
			Expect(at.IsZero()).To(BeFalse())
			Expect(counterOf(ctx, database)).NotTo(HaveKey(fieldTimes), "only the transactions write the counter")

			other := open(ctx, client, database)
			second := write(ctx, other, "/pods/ns/b", []byte("b"), 0)
			Expect(second).To(Equal(first + 1))

			older, err := other.Range(ctx, podsAt(first))
			Expect(err).NotTo(HaveOccurred())
			Expect(older.Entries).To(Equal([]mvcc.Entry{
				{
					Key:         "/pods/ns/a",
					Value:       []byte("a"),
					ModRevision: first,
				},
			}))
		})

	It("commits the group of another process with no abort while it records the slots of a write",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			recorder := open(ctx, client, database)
			written := write(ctx, recorder, "/pods/ns/a", []byte("a"), 0)
			recordNow(recorder)
			writtenAt, ok := slotOf(ctx, recorder, written)
			Expect(ok).To(BeTrue())

			holdIncrement := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: heldIncrement.Milliseconds()},
			}
			Expect(server.FailCommand(ctx, 1, []string{"findAndModify"}, holdIncrement)).To(Succeed())
			DeferCleanup(server.FailCommandOff)

			held := open(ctx, targetClient(ctx), database)
			aborted := abortedTransactions(ctx)
			result := startWrite(ctx, held, "/pods/ns/b", []byte("b"), 0)
			Eventually(ctx, runningIncrements(ctx)).Should(Equal(1), "the group of the other process waits in its increment")

			later := currentTime(ctx, recorder)
			Expect(later.After(writtenAt)).To(BeTrue(), "a later cluster time of the same revision changes its slot")
			Expect(recorder.recordSlots(ctx, []slotTime{{revision: written, at: later}})).To(Succeed())

			recordedAt, ok := slotOf(ctx, recorder, written)
			Expect(ok).To(BeTrue())
			Expect(recordedAt).To(Equal(later), "the record of the slot runs while the other group waits")

			Expect(receive(result).err).NotTo(HaveOccurred())
			Expect(abortedTransactions(ctx)-aborted).To(BeZero(), "the aborted transactions")
		})

	DescribeTable("records exact slots when the client commits a transaction again after a commit that ran",
		func(ctx SpecContext, failCommit func(ctx context.Context)) {
			database := server.NewDatabase()
			target := targetClient(ctx)
			driver := open(ctx, target, database)
			other := open(ctx, client, database)

			write(ctx, other, "/pods/ns/base", []byte("base"), 0)
			failCommit(ctx)

			next := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				time.Sleep(otherWriteDelay)

				revision := write(ctx, other, "/pods/ns/other", []byte("o"), 0)
				Expect(server.FailCommandOff(ctx)).To(Succeed())

				next <- revision
			}()

			revision := write(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			Expect(<-next).To(Equal(revision + 1))

			for _, writer := range []*Driver{driver, other} {
				recordNow(writer)
			}

			reader := open(ctx, client, database)

			atRevision, err := reader.Range(ctx, podsAt(revision))
			Expect(err).NotTo(HaveOccurred())
			Expect(atRevision.Entries).To(HaveLen(2))

			before, err := reader.Range(ctx, podsAt(revision-1))
			Expect(err).NotTo(HaveOccurred())
			Expect(before.Entries).To(HaveLen(1))
		},
		Entry("after a write concern error: WithTransaction commits again", func(ctx context.Context) {
			GinkgoHelper()

			writeConcernError := bson.D{
				{Key: "code", Value: codeWriteConcernFailed},
				{Key: "codeName", Value: "WriteConcernFailed"},
				{Key: "errmsg", Value: "the commit ran"},
				{Key: "errInfo", Value: bson.D{{Key: "wtimeout", Value: true}}},
			}
			data := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: 500},
				{Key: "writeConcernError", Value: writeConcernError},
			}

			Expect(server.FailCommand(ctx, 0, []string{"commitTransaction"}, data)).To(Succeed())
			DeferCleanup(server.FailCommandOff)
		}),
	)

	DescribeTable("reads the value of a stored entry in the transaction of a group only for a delete, whose tombstone "+
		"keeps the value",
		func(ctx SpecContext, value []byte, fields []string) {
			found := &foundFields{}
			monitored := clientWithMonitor(ctx, commitMonitor(&event.CommandMonitor{Succeeded: found.succeeded}))
			driver := open(ctx, monitored, server.NewDatabase())
			revision := write(ctx, driver, "/pods/ns/a", []byte("a"), 0)

			found.take()
			write(ctx, driver, "/pods/ns/a", value, revision)

			Expect(found.take()).To(ConsistOf(ConsistOf(fields)))
		},
		Entry(
			"an update reads the key and the revision",
			[]byte("b"),
			[]string{sharedtypes.MongoDBIDField, fieldRev},
		),
		Entry(
			"a delete reads the whole document",
			nil,
			[]string{sharedtypes.MongoDBIDField, fieldValue, fieldRev},
		),
	)
})

// targetApp is the name of the client of the specs that turn on a fail point for one client.
const targetApp = "kube-accelerator-health-commands-target"

// heldIncrement is the wait of the increment of a group that a fail point holds, while a record of slots runs.
const heldIncrement = 2 * time.Second

// otherWriteDelay is the wait of the write of another process: after the first commit, and before the commit again.
const otherWriteDelay = 700 * time.Millisecond

// updates returns the number of the update commands in names.
func updates(names []string) int {
	count := 0

	for _, name := range names {
		if name == "update" {
			count++
		}
	}

	return count
}

// codeWriteConcernFailed is WriteConcernFailed, an error of a fail point: MongoDB does not know whether the commit ran.
const codeWriteConcernFailed = 64

// targetClient returns a client with the options of Connect and the name targetApp, until the spec ends.
func targetClient(ctx context.Context) *mongo.Client {
	GinkgoHelper()

	clientOptions := options.Client().
		ApplyURI(server.URI).
		SetAppName(targetApp).
		SetTimeout(clientTimeout).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).
		SetMonitor(commitMonitor(nil))

	target, err := mongo.Connect(clientOptions)
	Expect(err).NotTo(HaveOccurred())
	Expect(target.Ping(ctx, readpref.Primary())).To(Succeed())
	DeferCleanup(func() { Expect(Disconnect(target)).To(Succeed()) })

	return target
}
