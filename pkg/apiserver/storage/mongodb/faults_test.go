package mongodb

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// failCommand turns on the fail point failCommand for the next count commands of the drivers, until the spec ends.
func failCommand(ctx context.Context, count int, commands []string, data bson.D) {
	GinkgoHelper()

	data = append(data, bson.E{Key: "appName", Value: appName})
	Expect(server.FailCommand(ctx, count, commands, data)).To(Succeed())
	DeferCleanup(server.FailCommandOff)
}

var _ = Describe("The MongoDB driver with faults", func() {
	It("runs a write again after a WriteConflict in its transaction: one revision, with no gap", func(ctx SpecContext) {
		store, _ := newStore(ctx, client, server.NewDatabase())
		start := createPod(ctx, store, "start")
		watcher := watchFrom(ctx, store, start)

		failCommand(ctx, 2, []string{"findAndModify"}, bson.D{
			{Key: "errorCode", Value: 112},
			{Key: "errorLabels", Value: bson.A{"TransientTransactionError"}},
		})

		Expect(createPod(ctx, store, "conflict")).To(Equal(start + 1))
		Expect(nextEvent(watcher).Object).To(And(
			HaveField("ObjectMeta.Name", "conflict"),
			HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
		))
		Consistently(watcher.ResultChan()).
			WithTimeout(time.Second).
			ShouldNot(Receive())
	})

	It("commits a write again after an UnknownTransactionCommitResult of WriteConcernFailed (64): one revision, with "+
		"no gap",
		func(ctx SpecContext) {
			store, _ := newStore(ctx, client, server.NewDatabase())
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)

			failCommand(ctx, 1, []string{"commitTransaction"}, bson.D{
				{Key: "errorCode", Value: 64},
				{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}},
			})

			Expect(createPod(ctx, store, "unknown")).To(Equal(start + 1))
			Expect(nextEvent(watcher).Object).To(And(
				HaveField("ObjectMeta.Name", "unknown"),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
			))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())
		})
})
