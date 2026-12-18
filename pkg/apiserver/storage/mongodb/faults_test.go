package mongodb

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// failCommand turns on the fail point failCommand for the next count commands of the clients of the drivers. It turns
// the fail point off at the end of the spec.
func failCommand(ctx context.Context, count int, commands []string, data bson.D) {
	GinkgoHelper()

	Expect(server.FailCommand(ctx, count, commands, append(data, bson.E{Key: "appName", Value: appName}))).
		To(Succeed())
	DeferCleanup(server.FailCommandOff)
}

var _ = Describe("The MongoDB driver with faults", func() {
	It("runs a write again after a WriteConflict in its transaction: one revision, with no gap", func(ctx SpecContext) {
		s, _ := newStore(ctx, client, server.NewDatabase())
		start := createPod(ctx, s, "start")
		w := watchFrom(ctx, s, start)

		failCommand(ctx, 2, []string{"findAndModify"}, bson.D{{Key: "errorCode", Value: 112},
			{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}}})

		Expect(createPod(ctx, s, "conflict")).To(Equal(start + 1))
		Expect(nextEvent(w).Object).To(And(HaveField("ObjectMeta.Name", "conflict"),
			HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1))))
		Consistently(w.ResultChan()).WithTimeout(time.Second).ShouldNot(Receive())
	})

	It("commits a write again after an UnknownTransactionCommitResult: one revision, with no gap",
		func(ctx SpecContext) {
			s, _ := newStore(ctx, client, server.NewDatabase())
			start := createPod(ctx, s, "start")
			w := watchFrom(ctx, s, start)

			// A commit that waits too long for a majority fails with WriteConcernFailed (64): MongoDB does not know
			// whether it committed. This code tells no change of the state of the server. After ShutdownInProgress
			// (91), the client waits up to 10 seconds for a new check of the primary.
			failCommand(ctx, 1, []string{"commitTransaction"}, bson.D{{Key: "errorCode", Value: 64},
				{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}})

			Expect(createPod(ctx, s, "unknown")).To(Equal(start + 1))
			Expect(nextEvent(w).Object).To(And(HaveField("ObjectMeta.Name", "unknown"),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1))))
			Consistently(w.ResultChan()).WithTimeout(time.Second).ShouldNot(Receive())
		})
})
