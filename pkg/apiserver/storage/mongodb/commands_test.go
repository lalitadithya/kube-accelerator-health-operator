package mongodb

import (
	"context"
	"slices"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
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

// pendingOf returns a copy of the pending slots of driver, with no assertion under pendingMu, which would block Close.
func pendingOf(driver *Driver) []slotTime {
	driver.pendingMu.Lock()
	defer driver.pendingMu.Unlock()

	return slices.Clone(driver.pending)
}

// resetTimer starts the timer of the pending slots of driver again with delay, as startFlush does under pendingMu.
func resetTimer(driver *Driver, delay time.Duration) {
	GinkgoHelper()

	driver.pendingMu.Lock()

	timer := driver.flush
	if timer != nil {
		timer.Reset(delay)
	}
	driver.pendingMu.Unlock()

	Expect(timer).NotTo(BeNil(), "the driver has a timer")
}

// recordNow records the pending slots of driver, as Close does under pendingMu.
func recordNow(driver *Driver) {
	driver.pendingMu.Lock()
	defer driver.pendingMu.Unlock()

	driver.recordPending()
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
		SetAppName(appName).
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

// slotOf returns the slot of revision in the document of the counter, and reports whether the slot holds revision.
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
				Key:            "/pods/ns/a",
				Value:          []byte("a"),
				ModRevision:    revision,
				CreateRevision: revision,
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
	It("records the slot of a write in the increment of the next write of the process, with no command of its own, "+
		"and with a timer when no write follows",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			monitored, log := monitoredClient(ctx)
			driver := open(ctx, monitored, database)
			driver.delay = time.Hour

			first := write(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			_, ok := slotOf(ctx, driver, first)
			Expect(ok).To(BeFalse(), "the slot of the last write waits for the next write")

			second := write(ctx, driver, "/pods/ns/b", []byte("b"), 0)
			at, ok := slotOf(ctx, driver, first)
			Expect(ok).To(BeTrue())
			Expect(at.IsZero()).To(BeFalse())

			other := open(ctx, client, database)
			older, err := other.Range(ctx, podsAt(first))
			Expect(err).NotTo(HaveOccurred())
			Expect(older.Entries).To(Equal([]mvcc.Entry{
				{
					Key:            "/pods/ns/a",
					Value:          []byte("a"),
					ModRevision:    first,
					CreateRevision: first,
				},
			}))

			Expect(pendingOf(driver)).To(HaveLen(2))
			log.take()
			resetTimer(driver, 50*time.Millisecond)

			Eventually(func() bool {
				_, ok := slotOf(ctx, driver, second)

				return ok
			}).
				WithTimeout(5 * time.Second).
				Should(BeTrue())
			Expect(updates(log.take())).To(Equal(1))

			third := write(ctx, other, "/pods/ns/c", []byte("c"), 0)
			atSecond, err := driver.Range(ctx, podsAt(second))
			Expect(err).NotTo(HaveOccurred())
			Expect(atSecond.Entries).To(HaveLen(2))
			Expect(third).To(Equal(second + 1))
		})

	DescribeTable("records exact slots when the client commits a transaction again after a commit that ran",
		func(ctx SpecContext, failCommit func(ctx context.Context)) {
			database := server.NewDatabase()
			target := targetClient(ctx)
			driver := open(ctx, target, database)
			driver.delay = time.Hour
			other := open(ctx, client, database)
			other.delay = time.Hour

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
})

// targetApp is the name of the client of the specs that turn on a fail point for one client.
const targetApp = "kube-accelerator-health-commands-target"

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
