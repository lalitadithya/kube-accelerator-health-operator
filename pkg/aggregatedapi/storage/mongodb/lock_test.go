package mongodb

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock/valkeytest"
)

// The times of the specs of a held lock.
const (
	// heldCommit is the wait of a commit that a fail point holds.
	heldCommit = time.Second

	// valkeyPause is the time for which Valkey runs no write command in the spec of a failed release.
	valkeyPause = 4 * time.Second

	// releaseWait is the longest wait of a group for a release that Valkey does not answer, with a margin.
	releaseWait = 650 * time.Millisecond
)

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

	It("gives the writes of a group their revisions when Valkey does not answer the release of the lock",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			driver := openLocked(ctx, targetClient(ctx), database, newLockClient(valkeyServer, time.Minute))

			holdCommit := bson.D{
				{Key: "appName", Value: targetApp},
				{Key: "blockConnection", Value: true},
				{Key: "blockTimeMS", Value: heldCommit.Milliseconds()},
			}
			Expect(server.FailCommand(ctx, 1, []string{"commitTransaction"}, holdCommit)).To(Succeed())
			DeferCleanup(server.FailCommandOff)

			result := startWrite(ctx, driver, "/pods/ns/a", []byte("a"), 0)
			Eventually(lockHeld(ctx, valkeyServer, database)).Should(BeTrue())

			valkeyClient := valkeyServer.Client()
			pauseWrites := valkeyClient.B().
				ClientPause().
				Timeout(valkeyPause.Milliseconds()).
				Write().
				Build()
			Expect(valkeyClient.Do(ctx, pauseWrites).Error()).To(Succeed())
			DeferCleanup(func(ctx context.Context) error {
				return valkeyClient.Do(ctx, valkeyClient.B().ClientUnpause().Build()).Error()
			})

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
