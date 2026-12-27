package mongodb

import (
	"context"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock/valkeytest"
)

// The load of the spec of the stores that take turns.
const (
	// turnStores is the number of the stores, each with its own clients, as the apiservers.
	turnStores = 3

	// turnWriters is the number of the writers of each store.
	turnWriters = 4

	// turnCreates is the number of the creates of each writer.
	turnCreates = 20
)

// The times of the specs of a held lock.
const (
	// heldCommit is the wait of a commit that a fail point holds.
	heldCommit = time.Second

	// valkeyPause is the time for which Valkey runs no write command in the spec of a failed release.
	valkeyPause = 4 * time.Second

	// releaseWait is the longest wait of a group for a release that Valkey does not answer, with a margin.
	releaseWait = 500 * time.Millisecond

	// fallbackWait is the longest time of a write while Valkey does not answer: one timeout, and the transaction.
	fallbackWait = 500 * time.Millisecond
)

// startValkey starts a Valkey for one spec, and removes it at the end of the spec.
func startValkey(ctx context.Context) *valkeytest.Server {
	GinkgoHelper()

	ownValkey, err := valkeytest.Start(ctx, valkeytest.Options{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(ownValkey.Stop)

	return ownValkey
}

// openLocked opens the driver of the resource pods in database on mongoClient with the lock, until the spec ends.
func openLocked(
	ctx context.Context,
	mongoClient *mongo.Client,
	database string,
	groupLock *grouplock.Client,
) *Driver {
	GinkgoHelper()

	driver, err := Open(ctx, mongoClient, database, "pods", groupOptions, groupLock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// holdLock sets the lock of the Pods of database in the Valkey of valkeyServer for another holder, for ttl.
func holdLock(ctx context.Context, valkeyServer *valkeytest.Server, database string, ttl time.Duration) {
	GinkgoHelper()

	valkeyClient := valkeyServer.Client()
	setLock := valkeyClient.B().
		Set().
		Key(grouplock.Key(database, "pods")).
		Value("another-holder").
		PxMilliseconds(ttl.Milliseconds()).
		Build()

	Expect(valkeyClient.Do(ctx, setLock).Error()).To(Succeed())
}

// lockHeld returns whether a holder has the lock of the Pods of database in the Valkey of valkeyServer.
func lockHeld(ctx context.Context, valkeyServer *valkeytest.Server, database string) func() bool {
	return func() bool {
		GinkgoHelper()

		valkeyClient := valkeyServer.Client()
		lockExists := valkeyClient.B().
			Exists().
			Key(grouplock.Key(database, "pods")).
			Build()

		count, err := valkeyClient.Do(ctx, lockExists).AsInt64()
		Expect(err).NotTo(HaveOccurred())

		return count == 1
	}
}

var _ = Describe("The MongoDB driver with the lock of the groups", func() {
	It("takes turns with the groups of the other apiservers: no transaction aborts on the counter",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			drivers := make([]*Driver, turnStores)

			for i := range drivers {
				drivers[i] = openLocked(ctx, connect(ctx), database, newLockClient(valkeyServer, lockTTL))
			}

			aborted := abortedTransactions(ctx)

			var wg sync.WaitGroup

			for writer := range turnStores * turnWriters {
				driver := drivers[writer%turnStores]

				wg.Go(func() {
					defer GinkgoRecover()

					for create := range turnCreates {
						write(ctx, driver, fmt.Sprintf("/pods/ns/w%02d-%03d", writer, create), []byte("value"), 0)
					}
				})
			}

			wg.Wait()

			Expect(abortedTransactions(ctx) - aborted).To(BeZero(), "the aborted transactions")
		})

	It("waits for a lock that a stopped holder keeps, and commits when the TTL frees the lock", func(ctx SpecContext) {
		database := server.NewDatabase()
		driver := openLocked(ctx, client, database, newLockClient(valkeyServer, lockTTL))
		holdLock(ctx, valkeyServer, database, lockTTL)

		started := time.Now()
		write(ctx, driver, "/pods/ns/a", []byte("a"), 0)
		Expect(time.Since(started)).To(And(
			BeNumerically(">=", lockTTL/2),
			BeNumerically("<", 2*lockTTL),
		))
	})

	It("commits the groups with no lock and no wait for Valkey while Valkey does not answer", func(ctx SpecContext) {
		ownValkey := startValkey(ctx)
		database := server.NewDatabase()
		driver := openLocked(ctx, client, database, newLockClient(ownValkey, lockTTL))
		write(ctx, driver, "/pods/ns/before", []byte("before"), 0)

		Expect(ownValkey.Pause(ctx)).To(Succeed())
		DeferCleanup(ownValkey.Unpause)

		for _, key := range []string{"/pods/ns/timeout", "/pods/ns/skip"} {
			started := time.Now()
			write(ctx, driver, key, []byte("down"), 0)
			Expect(time.Since(started)).To(BeNumerically("<", fallbackWait), "the group %s waits at most one timeout", key)
		}
	})

	It("gives the writes of a group their revisions when Valkey does not answer the release of the lock",
		func(ctx SpecContext) {
			ownValkey := startValkey(ctx)
			database := server.NewDatabase()
			driver := openLocked(ctx, targetClient(ctx), database, newLockClient(ownValkey, time.Minute))

			holdCommit := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: heldCommit.Milliseconds()},
			}
			Expect(server.FailCommand(ctx, 1, []string{"commitTransaction"}, holdCommit)).To(Succeed())
			DeferCleanup(server.FailCommandOff)

			result := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			Eventually(lockHeld(ctx, ownValkey, database)).Should(BeTrue())

			valkeyClient := ownValkey.Client()
			pauseWrites := valkeyClient.B().
				ClientPause().
				Timeout(valkeyPause.Milliseconds()).
				Write().
				Build()
			Expect(valkeyClient.Do(ctx, pauseWrites).Error()).To(Succeed())

			paused := time.Now()
			written := receive(result)
			Expect(written.err).NotTo(HaveOccurred())
			Expect(written.ended.Sub(paused)).To(BeNumerically("<", heldCommit+releaseWait), "the release does not wait")
		})

	It("holds the lock until the majority commit of its group returns: the group of another apiserver waits for it",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			first := openLocked(ctx, targetClient(ctx), database, newLockClient(valkeyServer, time.Minute))
			second := openLocked(ctx, connect(ctx), database, newLockClient(valkeyServer, time.Minute))

			holdCommit := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: heldCommit.Milliseconds()},
			}
			Expect(server.FailCommand(ctx, 1, []string{"commitTransaction"}, holdCommit)).To(Succeed())
			DeferCleanup(server.FailCommandOff)

			firstResult := startWrite(ctx, first, "/pods/ns/a", []byte("a"), 0)
			Eventually(lockHeld(ctx, valkeyServer, database)).Should(BeTrue())

			secondResult := startWrite(ctx, second, "/pods/ns/b", []byte("b"), 0)
			Consistently(secondResult).
				WithTimeout(heldCommit/2).
				ShouldNot(Receive(), "the group of the other apiserver waits for the lock")

			firstWritten := receive(firstResult)
			secondWritten := receive(secondResult)
			Expect(firstWritten.err).NotTo(HaveOccurred())
			Expect(secondWritten.err).NotTo(HaveOccurred())
			Expect(secondWritten.revision).To(Equal(firstWritten.revision + 1))
			Expect(secondWritten.ended).To(BeTemporally(">=", firstWritten.ended), "the second group commits after")
		})
})
