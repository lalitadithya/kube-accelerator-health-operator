package mongodb

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"k8s.io/component-base/metrics/testutil"
)

// slotTimeout is the timeout of the client in the specs of the writes of the slots: shorter than blockedUpdate.
const slotTimeout = time.Second

// openSlots opens a driver of the resource slots on c, with a timer that waits for the specs, until the spec ends.
func openSlots(ctx context.Context, c *mongo.Client) *Driver {
	GinkgoHelper()

	d, err := Open(ctx, c, server.NewDatabase(), "slots")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	d.delay = time.Hour

	return d
}

// blockNextUpdate makes MongoDB hold the next update of targetApp for blockedUpdate, and then fail it.
func blockNextUpdate(ctx context.Context) {
	GinkgoHelper()

	Expect(server.FailCommand(ctx, 1, []string{"update"}, bson.D{{Key: "appName", Value: targetApp},
		{Key: "blockConnection", Value: true}, {Key: "blockTimeMS", Value: blockedUpdate.Milliseconds()},
		{Key: "errorCode", Value: codeBadValue}})).To(Succeed())
	DeferCleanup(server.FailCommandOff)
}

// slotFailures returns the count of the failed records of the slots of the resource slots.
func slotFailures() float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(slotRecordFailures.WithLabelValues("slots"))
	Expect(err).NotTo(HaveOccurred())

	return value
}

var _ = Describe("The writes of the pending slots of the MongoDB driver", func() {
	It("stop the write of the timer at the timeout of the client, and record the slots again", func(ctx SpecContext) {
		c, log := timedTargetClient(ctx, slotTimeout)
		d := openSlots(ctx, c)
		first := write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		blockNextUpdate(ctx)

		failures := slotFailures()
		endedBefore := log.updatesEnded()
		started := time.Now()
		resetTimer(d, 0)

		Eventually(log.updatesEnded).WithTimeout(blockedUpdate).Should(BeNumerically(">", endedBefore))
		Expect(time.Since(started)).To(BeNumerically("<", blockedUpdate))
		Expect(slotFailures()).To(Equal(failures + 1))

		Eventually(func() bool {
			_, ok := slotOf(ctx, d, first)

			return ok
		}).WithTimeout(blockedUpdate).Should(BeTrue())
	})

	It("stop the write at Close at the timeout of the client", func(ctx SpecContext) {
		c, _ := timedTargetClient(ctx, slotTimeout)
		d := openSlots(ctx, c)
		write(ctx, d, "/pods/ns/a", []byte("a"), 0)
		blockNextUpdate(ctx)

		failures := slotFailures()
		started := time.Now()

		Expect(d.Close()).To(Succeed())
		Expect(time.Since(started)).To(And(BeNumerically(">=", slotTimeout/2), BeNumerically("<", blockedUpdate)))
		Expect(slotFailures()).To(Equal(failures + 1))
	})
})
