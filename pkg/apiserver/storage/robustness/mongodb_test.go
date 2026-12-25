package robustness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The failures of a MongoDB replica set.
const (
	// pauseTime is the time of a paused primary.
	pauseTime = 5 * time.Second

	// stepDownSeconds is the time for which a primary that steps down does not stand for an election.
	stepDownSeconds = 10
)

// The document of the counter of the revisions of the Pods, as the MongoDB driver keeps it.
const (
	// counterCollection is the collection of the counter.
	counterCollection = "pods_meta"

	// counterID is the ID of the document of the counter.
	counterID = "revision"
)

var _ = Describe("The storage layer on a MongoDB replica set with failures", Label("robustness"), Ordered, func() {
	var replicaSet *mongodbtest.ReplicaSet

	BeforeAll(func(ctx SpecContext) {
		var err error

		replicaSet, err = mongodbtest.StartReplicaSet(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)
		DeferCleanup(conformance.CheckCaches(cacheCheckPeriod))
	})

	DescribeTable("keeps dense revisions, exact watches, lists that are the fold of the events, and linearizable "+
		"reads and writes",
		func(ctx SpecContext, servers int) {
			runBackend := &mongoBackend{
				replicaSet: replicaSet,
				database:   replicaSet.NewDatabase(),
			}

			checkRun(ctx, newRun(ctx, runBackend, servers))
		},
		Entry("with two apiservers on separate clients", 2),
	)
})

// mongoBackend is the MongoDB replica set of a run, with the new database of the run.
type mongoBackend struct {
	// replicaSet is the replica set of the run.
	replicaSet *mongodbtest.ReplicaSet

	// database is the new database of the run.
	database string
}

// open implements backend: a driver on a new client of the replica set, in the database of the run.
func (m *mongoBackend) open(ctx context.Context) mvcc.Driver {
	GinkgoHelper()

	client, err := mongodb.Connect(ctx, m.replicaSet.URI, timeout())
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(mongodb.Disconnect(client)).To(Succeed()) })

	driver, err := mongodb.Open(ctx, client, m.database, "pods", groupOptions())
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// waitHealthy implements backend: it waits for a primary and two secondaries.
func (m *mongoBackend) waitHealthy(ctx context.Context) error {
	return m.replicaSet.WaitHealthy(ctx)
}

// unsent implements backend: never, as the driver sends a lost commit again, also on a new connection.
func (m *mongoBackend) unsent(error) bool {
	return false
}

// faults implements backend: the failures of the replica set, in their order.
func (m *mongoBackend) faults() []fault {
	return []fault{
		{
			name: "step down the primary",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				primary, err := m.replicaSet.Primary(ctx)
				if err != nil {
					return "", err
				}

				return fmt.Sprintf("member %d", primary), m.replicaSet.StepDown(ctx, stepDownSeconds)
			},
		},
		{
			name: "pause the primary",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				primary, err := m.replicaSet.Primary(ctx)
				if err != nil {
					return "", err
				}

				if err := m.replicaSet.Pause(ctx, primary); err != nil {
					return "", err
				}

				sleep(ctx, pauseTime)

				unpauseErr := m.replicaSet.Unpause(context.WithoutCancel(ctx), primary)

				return fmt.Sprintf("member %d for %v", primary, pauseTime), unpauseErr
			},
		},
		{
			name: "kill the cursors of the change streams",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				before := testRun.storeSessions()
				killed := 0

				var errs []error

				for attempt := 1; attempt <= killAttempts; attempt++ {
					cursors, err := m.replicaSet.KillChangeStreams(ctx, m.database)
					killed += cursors

					if err != nil {
						errs = append(errs, err)
					}

					if !testRun.resumed(ctx, before) {
						continue
					}

					detail := fmt.Sprintf("%d cursors in %d kills, and the watch of each store resumed", killed, attempt)

					if len(errs) > 0 {
						killErrors := strings.ReplaceAll(errors.Join(errs...).Error(), "\n", "; ")
						detail += fmt.Sprintf("; %d kills with an error: %s", len(errs), killErrors)
					}

					return detail, nil
				}

				resumeErr := fmt.Errorf(
					"a watch of a store did not resume after %d kills: %w",
					killAttempts,
					errors.Join(errs...),
				)

				return fmt.Sprintf("%d cursors", killed), resumeErr
			},
		},
		{
			name: "restart a secondary",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				primary, err := m.replicaSet.Primary(ctx)
				if err != nil {
					return "", err
				}

				secondary := (primary + 1) % 3

				return fmt.Sprintf("member %d", secondary), m.replicaSet.Restart(ctx, secondary)
			},
		},
		{
			name: "restart the primary",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				primary, err := m.replicaSet.Primary(ctx)
				if err != nil {
					return "", err
				}

				return fmt.Sprintf("member %d", primary), m.replicaSet.Restart(ctx, primary)
			},
		},
		{
			name: "abandon a transaction that holds the counter",
			inject: func(ctx context.Context, testRun *run) (string, error) {
				filter := bson.D{{Key: "_id", Value: counterID}}
				increment := bson.D{{Key: "$inc", Value: bson.D{{Key: "value", Value: int64(1)}}}}
				held, err := m.replicaSet.AbandonTransaction(ctx, m.database, counterCollection, filter, increment)

				return fmt.Sprintf("the counter was held for %v", held.Round(time.Millisecond)), err
			},
		},
	}
}
