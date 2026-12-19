package mongodb

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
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
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The specs of the commands of a write. A create and an update send three commands, and a delete four. The increment
// of the counter records the pending slots of the last write of the process. A timer records the slots of a write
// that no other write follows.

// commandLog records the names of the commands that a client sends to MongoDB. It leaves out the commands that monitor
// the servers, and the commands of the sessions and of the change streams. It also counts the updates that ended.
type commandLog struct {
	mu      sync.Mutex
	names   []string
	updated int
}

// ignoredCommands are the commands that the log leaves out.
var ignoredCommands = []string{"hello", "isMaster", "ping", "endSessions", "aggregate", "getMore", "killCursors"}

func (l *commandLog) started(_ context.Context, e *event.CommandStartedEvent) {
	if slices.Contains(ignoredCommands, e.CommandName) {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.names = append(l.names, e.CommandName)
}

// ended counts an update that ended, with success or with an error.
func (l *commandLog) ended(name string) {
	if name != "update" {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.updated++
}

// updatesEnded returns the number of the updates that ended.
func (l *commandLog) updatesEnded() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.updated
}

// monitor returns the command monitor of the log, with the commit monitor of Connect.
func (l *commandLog) monitor() *event.CommandMonitor {
	return commitMonitor(&event.CommandMonitor{Started: l.started,
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) { l.ended(e.CommandName) },
		Failed:    func(_ context.Context, e *event.CommandFailedEvent) { l.ended(e.CommandName) }})
}

// pendingOf returns a copy of the pending pairs of d. It asserts nothing under writeMu: a failed assertion that holds
// the lock would block the Close of the driver at the end of the spec.
func pendingOf(d *Driver) []slotTime {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	return slices.Clone(d.pending)
}

// resetTimer starts the timer of the pending pairs of d again after after, as startFlush does under writeMu.
func resetTimer(d *Driver, after time.Duration) {
	GinkgoHelper()

	d.writeMu.Lock()
	timer := d.flush
	if timer != nil {
		timer.Reset(after)
	}
	d.writeMu.Unlock()

	Expect(timer).NotTo(BeNil(), "the driver has a timer")
}

// recordNow records the pending pairs of d, as Close does under writeMu, and reports whether none is left.
func recordNow(d *Driver) bool {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	return d.recordPending()
}

// take returns the commands since the last take, and clears the log.
func (l *commandLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	names := l.names
	l.names = nil

	return names
}

// monitoredClient returns a client of the server of the suite with the options of Connect and a command log. It
// disconnects at the end of the spec.
func monitoredClient(ctx context.Context) (*mongo.Client, *commandLog) {
	GinkgoHelper()

	log := &commandLog{}

	c, err := mongo.Connect(options.Client().ApplyURI(server.URI).SetAppName(appName).SetTimeout(clientTimeout).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).SetMonitor(log.monitor()))
	Expect(err).NotTo(HaveOccurred())
	Expect(c.Ping(ctx, readpref.Primary())).To(Succeed())
	DeferCleanup(func() { Expect(Disconnect(c)).To(Succeed()) })

	return c, log
}

// slotOf returns the slot of revision in the document of the counter, and reports whether the slot holds revision.
func slotOf(ctx context.Context, d *Driver, revision int64) (bson.Timestamp, bool) {
	GinkgoHelper()

	at, ok, err := d.sharedTimeOf(ctx, revision)
	Expect(err).NotTo(HaveOccurred())

	return at, ok
}

// writePrevious writes value at key through the driver with the previous entry, and returns the revision.
func writePrevious(ctx context.Context, d *Driver, key string, value []byte, expected int64,
	previous mvcc.Previous) int64 {
	GinkgoHelper()

	revision, err := d.Write(ctx, key, value, expected, previous)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

var _ = Describe("The commands of a write of the MongoDB driver", func() {
	It("sends three commands for a create and an update and four for a delete with the previous entry, and reads the "+
		"entry in the transaction with no previous entry", func(ctx SpecContext) {
		c, log := monitoredClient(ctx)
		d := open(ctx, c, server.NewDatabase())
		// The slots of these writes go with the next write, so no timer adds a command.
		d.delay = time.Hour
		log.take()

		created := writePrevious(ctx, d, "/pods/ns/a", []byte("a"), 0, mvcc.Previous{})
		Expect(log.take()).To(Equal([]string{"findAndModify", "insert", "commitTransaction"}))

		updated := writePrevious(ctx, d, "/pods/ns/a", []byte("b"), created,
			mvcc.Previous{CreateRevision: created, Value: []byte("a")})
		Expect(log.take()).To(Equal([]string{"findAndModify", "update", "commitTransaction"}))

		changed := writePrevious(ctx, d, "/pods/ns/a", []byte("c"), updated, mvcc.Previous{})
		Expect(log.take()).To(Equal([]string{"findAndModify", "find", "update", "commitTransaction"}))

		deleted := writePrevious(ctx, d, "/pods/ns/a", nil, changed,
			mvcc.Previous{CreateRevision: created, Value: []byte("c")})
		Expect(log.take()).To(Equal([]string{"findAndModify", "update", "delete", "commitTransaction"}))

		again := writePrevious(ctx, d, "/pods/ns/b", []byte("b"), 0, mvcc.Previous{})
		writePrevious(ctx, d, "/pods/ns/b", nil, again, mvcc.Previous{})
		Expect(log.take()).To(Equal([]string{"findAndModify", "insert", "commitTransaction",
			"findAndModify", "find", "update", "delete", "commitTransaction"}))

		// The increments recorded the slot of each write but the last one.
		for _, revision := range []int64{created, updated, changed, deleted, again} {
			_, ok := slotOf(ctx, d, revision)
			Expect(ok).To(BeTrue(), "the slot of the revision %d", revision)
		}
	})

	It("records the slot of a write in the increment of the next write of the process, with no command of its own, "+
		"and with a timer when no write follows", func(ctx SpecContext) {
		database := server.NewDatabase()
		c, log := monitoredClient(ctx)
		d := open(ctx, c, database)
		d.delay = time.Hour

		first := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		_, ok := slotOf(ctx, d, first)
		Expect(ok).To(BeFalse(), "the slot of the last write waits for the next write")

		second := write(ctx, d, "/pods/ns/b", []byte("b"), 0)
		at, ok := slotOf(ctx, d, first)
		Expect(ok).To(BeTrue())
		Expect(at.IsZero()).To(BeFalse())

		// The slot is the state of exactly the revision: another process with no record reads it there.
		other := open(ctx, client, database)
		older, err := other.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: first})
		Expect(err).NotTo(HaveOccurred())
		Expect(older.Entries).To(Equal([]mvcc.Entry{{Key: "/pods/ns/a", Value: []byte("a"), ModRevision: first,
			CreateRevision: first}}))

		// With no next write, the timer records both pairs of the write with one update.
		Expect(pendingOf(d)).To(HaveLen(2))
		log.take()
		resetTimer(d, 50*time.Millisecond)

		Eventually(func() bool {
			_, ok := slotOf(ctx, d, second)

			return ok
		}).WithTimeout(5 * time.Second).Should(BeTrue())
		Expect(updates(log.take())).To(Equal(1))

		third := write(ctx, other, "/pods/ns/c", []byte("c"), 0)
		atSecond, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: second})
		Expect(err).NotTo(HaveOccurred())
		Expect(atSecond.Entries).To(HaveLen(2))
		Expect(third).To(Equal(second + 1))
	})

	It("records the pending slot at Close, and never takes a slot back from a later revision", func(ctx SpecContext) {
		database := server.NewDatabase()
		d := open(ctx, client, database)
		d.delay = time.Hour
		d.shared = 2

		first := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		Expect(d.Close()).To(Succeed())

		_, ok := slotOf(ctx, d, first)
		Expect(ok).To(BeTrue(), "Close records the pending slot")

		// Another process writes two revisions: its slots take the place of the slot of first.
		other := open(ctx, client, database)
		other.shared = 2
		other.delay = time.Hour

		write(ctx, other, "/pods/ns/b", []byte("b"), 0)
		third := write(ctx, other, "/pods/ns/c", []byte("c"), 0)
		Expect(other.Close()).To(Succeed())

		_, ok = slotOf(ctx, other, third)
		Expect(ok).To(BeTrue())

		// A late record of first does not take back its slot from third.
		d.writeMu.Lock()
		d.pending = []slotTime{{revision: first, at: bson.Timestamp{T: 1, I: 1}}}
		d.writeMu.Unlock()
		recordNow(d)

		_, ok = slotOf(ctx, other, third)
		Expect(ok).To(BeTrue(), "a pending slot of an older revision does not take a later slot")
	})

	It("never takes a slot back from a later revision in the increment of the next write", func(ctx SpecContext) {
		database := server.NewDatabase()
		d := open(ctx, client, database)
		d.delay = time.Hour
		d.shared = 2

		write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		Expect(pendingOf(d)).To(HaveLen(2), "the pairs of the write wait for the next write")

		// Another process writes two revisions and records their pairs: they take both slots.
		other := open(ctx, client, database)
		other.shared = 2
		other.delay = time.Hour

		write(ctx, other, "/pods/ns/b", []byte("b"), 0)
		third := write(ctx, other, "/pods/ns/c", []byte("c"), 0)
		Expect(other.Close()).To(Succeed())

		_, ok := slotOf(ctx, other, third)
		Expect(ok).To(BeTrue())

		// The increment of the next write of d records the older pairs of d, and keeps the later slots.
		write(ctx, d, "/pods/ns/d", []byte("d"), 0)

		_, ok = slotOf(ctx, other, third)
		Expect(ok).To(BeTrue(), "the increment does not take the slot of third back")
		_, ok = slotOf(ctx, other, third-1)
		Expect(ok).To(BeTrue(), "the increment does not take the slot of the revision before third back")
	})

	It("keeps the pending slot when a transaction aborts, and records it with the next write", func(ctx SpecContext) {
		d := open(ctx, client, server.NewDatabase())
		d.delay = time.Hour

		first := write(ctx, d, "/pods/ns/a", []byte("a"), 0)

		_, err := d.Write(ctx, "/pods/ns/a", []byte("b"), first+5, mvcc.Previous{})
		Expect(err).To(MatchError(mvcc.ErrConflict))

		_, ok := slotOf(ctx, d, first)
		Expect(ok).To(BeFalse(), "the aborted transaction recorded nothing")

		write(ctx, d, "/pods/ns/b", []byte("b"), 0)

		_, ok = slotOf(ctx, d, first)
		Expect(ok).To(BeTrue())
	})

	It("keeps the pending slots when the timer fails to record them, and records them again", func(ctx SpecContext) {
		c, log := targetClient(ctx)
		d := open(ctx, c, server.NewDatabase())
		d.delay = time.Hour

		write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		second := write(ctx, d, "/pods/ns/b", []byte("b"), 0)

		_, ok := slotOf(ctx, d, second)
		Expect(ok).To(BeFalse(), "the slot of the last write is pending")

		// The next update of the client fails, and the update has no retry.
		Expect(server.FailCommand(ctx, 1, []string{"update"}, bson.D{{Key: "appName", Value: targetApp},
			{Key: "errorCode", Value: codeBadValue}})).To(Succeed())
		DeferCleanup(server.FailCommandOff)
		log.take()
		resetTimer(d, 0)

		Eventually(func() bool {
			_, ok := slotOf(ctx, d, second)

			return ok
		}).WithTimeout(10 * time.Second).Should(BeTrue())

		Expect(updates(log.take())).To(BeNumerically(">=", 2), "the failed record, then the record again")
	})

	// The update of the timer runs out of writeMu. A write of the process in that time records the same pairs in its
	// increment, and makes its own pairs pending. The timer must keep them, after an update that worked or failed.
	DescribeTable("lets a write of the process run while the update of the timer waits in MongoDB, and keeps the "+
		"pending pairs of that write",
		func(ctx SpecContext, updateFails bool) {
			c, log := targetClient(ctx)
			d := open(ctx, c, server.NewDatabase())
			d.delay = time.Hour

			first := write(ctx, d, "/pods/ns/a", []byte("a"), 0)

			// The next update of the client waits in MongoDB, as in an outage, then works or fails.
			data := bson.D{{Key: "appName", Value: targetApp}, {Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: blockedUpdate.Milliseconds()}}
			if updateFails {
				data = append(data, bson.E{Key: "errorCode", Value: codeBadValue})
			}

			Expect(server.FailCommand(ctx, 1, []string{"update"}, data)).To(Succeed())
			DeferCleanup(server.FailCommandOff)
			log.take()

			// Open sent an update too, so the spec counts from here.
			ended := log.updatesEnded()
			resetTimer(d, 0)

			var sent []string

			Eventually(func() []string {
				sent = append(sent, log.take()...)

				return sent
			}).Should(ContainElement("update"), "the timer sent its update")

			started := time.Now()
			second := write(ctx, d, "/pods/ns/b", []byte("b"), 0)
			Expect(time.Since(started)).To(BeNumerically("<", blockedUpdate/2), "the write waited for the timer")
			Expect(second).To(Equal(first + 1))

			// The increment of the second write recorded the slots of the first one.
			_, ok := slotOf(ctx, d, first)
			Expect(ok).To(BeTrue())

			// The update of the timer ends. Then the timer compares the pending pairs under writeMu, a moment later.
			Eventually(log.updatesEnded).WithTimeout(2 * blockedUpdate).Should(Equal(ended + 1))
			time.Sleep(timerSettle)

			pending := pendingOf(d)
			Expect(pending).To(HaveLen(2), "the pending pairs of the second write: %v", pending)
			Expect(pending[0].revision).To(Equal(first))
			Expect(pending[1].revision).To(Equal(second))

			_, ok = slotOf(ctx, d, first)
			Expect(ok).To(BeTrue(), "the late update keeps the slots of the increment")
		},
		Entry("the update works", false),
		Entry("the update fails", true),
	)

	// A commit that ran can fail at the client: then the client of MongoDB commits again, and the second commit answers
	// with the newest time of the member, after the commit of another process. The driver then keeps no slot from the
	// reply of the commit. The next write of the other process records the slot from the time of its increment.
	DescribeTable("records exact slots when the client commits a transaction again after a commit that ran",
		func(ctx SpecContext, failCommit func(ctx context.Context)) {
			database := server.NewDatabase()
			c, _ := targetClient(ctx)
			d := open(ctx, c, database)
			d.delay = time.Hour
			other := open(ctx, client, database)
			other.delay = time.Hour

			write(ctx, other, "/pods/ns/base", []byte("base"), 0)
			failCommit(ctx)

			// The write of the other process waits for the counter until the first commit ran, then commits before
			// the commit again. The goroutine ends before the spec, so its context still runs.
			next := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				time.Sleep(700 * time.Millisecond)

				revision := write(ctx, other, "/pods/ns/other", []byte("o"), 0)
				Expect(server.FailCommandOff(ctx)).To(Succeed())

				next <- revision
			}()

			revision := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
			Expect(<-next).To(Equal(revision + 1))

			for _, writer := range []*Driver{d, other} {
				recordNow(writer)
			}

			// A process with no record reads the revision of the commit, and the one before it, through the slots.
			reader := open(ctx, client, database)

			at, err := reader.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: revision})
			Expect(err).NotTo(HaveOccurred())
			Expect(at.Entries).To(HaveLen(2))

			before, err := reader.Range(ctx, mvcc.RangeRequest{Start: "/pods/", End: "/pods0", Revision: revision - 1})
			Expect(err).NotTo(HaveOccurred())
			Expect(before.Entries).To(HaveLen(1))
		},
		Entry("after a write concern error: WithTransaction commits again", func(ctx context.Context) {
			GinkgoHelper()

			Expect(server.FailCommand(ctx, 0, []string{"commitTransaction"}, bson.D{{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: 500},
				{Key: "writeConcernError", Value: bson.D{{Key: "code", Value: codeWriteConcernFailed},
					{Key: "codeName", Value: "WriteConcernFailed"}, {Key: "errmsg", Value: "the commit ran"},
					{Key: "errInfo", Value: bson.D{{Key: "wtimeout", Value: true}}}}}})).To(Succeed())
			DeferCleanup(server.FailCommandOff)
		}),
		Entry("after a network error: the command commits again", func(ctx context.Context) {
			GinkgoHelper()

			Expect(server.Admin().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint",
				Value: "participantReturnNetworkErrorForCommitAfterExecutingCommitLogic"},
				{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}}).Err()).To(Succeed())
			DeferCleanup(func(ctx context.Context) {
				Expect(server.Admin().Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint",
					Value: "participantReturnNetworkErrorForCommitAfterExecutingCommitLogic"},
					{Key: "mode", Value: "off"}}).Err()).To(Succeed())
			})

			Expect(server.FailCommand(ctx, 2, []string{"commitTransaction"}, bson.D{{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: 600}})).To(Succeed())
			DeferCleanup(server.FailCommandOff)
		}),
	)
})

// targetApp is the name of the client of the specs that turn on a fail point for one client.
const targetApp = "kube-accelerator-health-commands-target"

// blockedUpdate is the time for which a fail point holds an update of the timer in MongoDB. timerSettle is the time
// after the end of that update in which the timer compares the pending pairs.
const (
	blockedUpdate = 3 * time.Second
	timerSettle   = 200 * time.Millisecond
)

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

// The codes of the errors of MongoDB that the fail points of the specs give.
const (
	codeBadValue           = 2
	codeWriteConcernFailed = 64
)

// targetClient returns a client of the server of the suite with the options of Connect, the name targetApp and a
// command log. It disconnects at the end of the spec.
func targetClient(ctx context.Context) (*mongo.Client, *commandLog) {
	GinkgoHelper()

	log := &commandLog{}

	c, err := mongo.Connect(options.Client().ApplyURI(server.URI).SetAppName(targetApp).SetTimeout(clientTimeout).
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).SetMonitor(log.monitor()))
	Expect(err).NotTo(HaveOccurred())
	Expect(c.Ping(ctx, readpref.Primary())).To(Succeed())
	DeferCleanup(func() { Expect(Disconnect(c)).To(Succeed()) })

	return c, log
}

var _ = Describe("The commands of an update through the watch cache", func() {
	// The watch cache gives its object to an update of the store as a suggestion, with no create revision. The store
	// knows the create revision of that version from its list and from its watch, so the transaction reads nothing.
	It("sends three commands for an update with the object of the watch cache, and a create revision of the version",
		func(ctx SpecContext) {
			c, log := monitoredClient(ctx)
			database := server.NewDatabase()
			s, d := newStore(ctx, c, database)
			d.delay = time.Hour

			cacher := newCacher(ctx, s)

			created := createPod(ctx, s, "a")
			Eventually(func() string {
				pod := &example.Pod{}
				if err := cacher.Get(ctx, "/pods/ns/a", storage.GetOptions{ResourceVersion: "0"}, pod); err != nil {
					return ""
				}

				return pod.ResourceVersion
			}).Should(Equal(strconv.FormatInt(created, 10)))

			log.take()

			out := &example.Pod{}
			Expect(cacher.GuaranteedUpdate(ctx, "/pods/ns/a", out, false, nil,
				storage.SimpleUpdate(func(obj k8sruntime.Object) (k8sruntime.Object, error) {
					pod, ok := obj.(*example.Pod)
					if !ok {
						return nil, fmt.Errorf("not a Pod: %T", obj)
					}

					pod.Labels = map[string]string{"updated": "true"}

					return pod, nil
				}), nil)).To(Succeed())
			Expect(log.take()).To(Equal([]string{"findAndModify", "update", "commitTransaction"}))

			entry, _, err := d.Get(ctx, "/pods/ns/a")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry.CreateRevision).To(Equal(created))
			Expect(entry.ModRevision).To(Equal(revisionOf(out.ResourceVersion)))

			// A delete with the object of the watch cache needs no read either.
			Eventually(func() string {
				pod := &example.Pod{}
				if err := cacher.Get(ctx, "/pods/ns/a", storage.GetOptions{ResourceVersion: "0"}, pod); err != nil {
					return ""
				}

				return pod.ResourceVersion
			}).Should(Equal(out.ResourceVersion))

			cached := &example.Pod{}
			Expect(cacher.Get(ctx, "/pods/ns/a", storage.GetOptions{ResourceVersion: "0"}, cached)).To(Succeed())
			log.take()

			Expect(s.Delete(ctx, "/pods/ns/a", &example.Pod{}, nil, storage.ValidateAllObjectFunc, cached,
				storage.DeleteOptions{})).To(Succeed())
			Expect(log.take()).To(Equal([]string{"findAndModify", "update", "delete", "commitTransaction"}))
		})
})

// newCacher returns the watch cache of k8s.io/apiserver over the store, as the apiserver builds it, and stops it at
// the end of the spec. It waits until the cache is ready.
func newCacher(ctx context.Context, s *mvcc.Store) *cacherstorage.CacheDelegator {
	GinkgoHelper()

	cacher, err := cacherstorage.NewCacherFromConfig(cacherstorage.Config{
		Storage:             s,
		Versioner:           storage.APIObjectVersioner{},
		GroupResource:       schema.GroupResource{Resource: "pods"},
		EventsHistoryWindow: cacherstorage.DefaultEventFreshDuration,
		ResourcePrefix:      "/pods/",
		KeyFunc: func(obj k8sruntime.Object) (string, error) {
			return storage.NamespaceKeyFunc("/pods/", obj)
		},
		GetAttrsFunc: storage.DefaultNamespaceScopedAttr,
		NewFunc:      func() k8sruntime.Object { return &example.Pod{} },
		NewListFunc:  func() k8sruntime.Object { return &example.PodList{} },
		Codec:        codec,
	})
	Expect(err).NotTo(HaveOccurred())

	delegator := cacherstorage.NewCacheDelegator(cacher, s)
	DeferCleanup(func() {
		delegator.Stop()
		cacher.Stop()
	})

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	Expect(cacher.Wait(waitCtx)).To(Succeed())

	return delegator
}
