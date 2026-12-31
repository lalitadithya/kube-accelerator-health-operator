package postgresql

import (
	"context"
	"fmt"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// The waits and the values of the specs of the groups.
const (
	// orderWait is the wait between the starts of two writes, so that they enter the queue in this order.
	orderWait = 100 * time.Millisecond

	// shortDeadline is the deadline of the write that ends its group in the spec of the deadline.
	shortDeadline = 1500 * time.Millisecond

	// lateCommit is the sleep of the commit of the Pod late in the spec of the refusal at once, in seconds.
	lateCommit = 2

	// lostCommit is the sleep of the commit of the Pod lost, in seconds: the spec ends its connection before.
	lostCommit = 60
)

// slowCommitTrigger is the function of a deferred trigger of the specs: the commit of the create of the Pod %[2]s sleeps.
const slowCommitTrigger = `CREATE FUNCTION %[1]s.slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.key = convert_to('/pods/ns/%[2]s', 'UTF8') THEN
			PERFORM pg_sleep(%[3]d);
		END IF;
		RETURN NULL;
	END
	$$`

// writeResult is the result of a write of a spec.
type writeResult struct {
	// revision is the revision of the write.
	revision int64

	// err is the error of the write.
	err error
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

// holdRows takes the row locks of the rows that query selects in a transaction of the admin client, until the release.
func holdRows(ctx context.Context, query string, args ...any) (release func()) {
	GinkgoHelper()

	tx, err := server.Admin().BeginTx(ctx, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(rollback, tx)

	_, err = tx.ExecContext(ctx, query, args...)
	Expect(err).NotTo(HaveOccurred())

	return func() { Expect(tx.Rollback()).To(Succeed()) }
}

// startBlocker holds the counter of schemaName, and starts a create that waits for it in a group, until the release.
func startBlocker(ctx context.Context, driver *Driver, schemaName string) (<-chan writeResult, func()) {
	GinkgoHelper()

	release := holdRows(ctx, "SELECT revision FROM "+table(schemaName, sharedtypes.MetaSuffix)+" FOR UPDATE")
	blocker := startWrite(ctx, driver, "/pods/ns/blocker", podValue("blocker"), 0)

	waitsForLock := func() (int, error) {
		var waiting int

		err := server.Admin().
			QueryRowContext(
				ctx,
				"SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%' || $1 || '%'",
				schemaName,
			).
			Scan(&waiting)

		return waiting, err
	}
	Eventually(ctx, waitsForLock).Should(Equal(1))

	return blocker, release
}

// commitsOf returns the number of the transactions that wrote the events of the revisions from first to last.
func commitsOf(ctx context.Context, schemaName string, first, last int64) int {
	GinkgoHelper()

	var commits int

	query := "SELECT count(DISTINCT xmin::text) FROM " + table(schemaName, eventsSuffix) +
		" WHERE revision BETWEEN $1 AND $2"
	Expect(server.Admin().QueryRowContext(ctx, query, first, last).Scan(&commits)).To(Succeed())

	return commits
}

// installSlowCommit adds a deferred trigger to schemaName: the commit of a create of the Pod name sleeps for seconds.
func installSlowCommit(ctx context.Context, schemaName, name string, seconds int) {
	GinkgoHelper()

	quotedSchema := pq.QuoteIdentifier(schemaName)
	createFunction := fmt.Sprintf(slowCommitTrigger, quotedSchema, name, seconds)
	createTrigger := fmt.Sprintf(
		"CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON %s DEFERRABLE INITIALLY DEFERRED FOR EACH ROW "+
			"EXECUTE FUNCTION %s.slow_commit()",
		table(schemaName, sharedtypes.ObjectsSuffix),
		quotedSchema,
	)

	for _, statement := range []string{createFunction, createTrigger} {
		_, err := server.Admin().ExecContext(ctx, statement)
		Expect(err).NotTo(HaveOccurred())
	}
}

// committerOf returns the process ID of the commit that sleeps in the deferred trigger.
func committerOf(ctx context.Context) int {
	GinkgoHelper()

	var pid int

	sleeper := "SELECT pid FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query = 'COMMIT'"

	Eventually(ctx, func() error {
		return server.Admin().
			QueryRowContext(ctx, sleeper).
			Scan(&pid)
	}).Should(Succeed())

	return pid
}

var _ = Describe("The groups of writes of the PostgreSQL driver", func() {
	It("commits the writes that wait for a group in one transaction: consecutive revisions in queue order, and a "+
		"conflict for a create of a stored key",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			driver := open(ctx, client, schemaName)
			write(ctx, driver, "/pods/ns/taken", podValue("taken"), 0)

			blocker, release := startBlocker(ctx, driver, schemaName)
			first := startWrite(ctx, driver, "/pods/ns/a", podValue("a"), 0)
			refused := startWrite(ctx, driver, "/pods/ns/taken", podValue("taken"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", podValue("b"), 0)
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())
			Expect(receive(first).revision).To(Equal(blocked.revision + 1))
			Expect(receive(refused).err).To(MatchError(sharederrors.ErrConflict))
			Expect(receive(second).revision).To(Equal(blocked.revision + 2))

			Expect(commitsOf(ctx, schemaName, blocked.revision+1, blocked.revision+2)).To(Equal(1), "one commit")
			Expect(commitsOf(ctx, schemaName, blocked.revision, blocked.revision+2)).To(Equal(2))
		})

	It("checks each write against the earlier writes of its group: a delete and a create of one key pass in one "+
		"commit, with an event each, and a second update of a key gets a conflict",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)
			recreated := write(ctx, driver, "/pods/ns/recreated", podValue("recreated"), 0)
			updated := write(ctx, driver, "/pods/ns/updated", podValue("updated"), 0)
			watcher := watchFrom(ctx, store, updated)

			blocker, release := startBlocker(ctx, driver, schemaName)
			deleted := startWrite(ctx, driver, "/pods/ns/recreated", nil, recreated)
			created := startWrite(ctx, driver, "/pods/ns/recreated", podValue("recreated"), 0)
			firstUpdate := startWrite(ctx, driver, "/pods/ns/updated", podValue("updated"), updated)
			secondUpdate := startWrite(ctx, driver, "/pods/ns/updated", podValue("updated"), updated)
			release()

			blocked := receive(blocker)
			Expect(receive(deleted).revision).To(Equal(blocked.revision + 1))
			Expect(receive(created).revision).To(Equal(blocked.revision + 2))
			Expect(receive(firstUpdate).revision).To(Equal(blocked.revision + 3))
			Expect(receive(secondUpdate).err).To(MatchError(sharederrors.ErrConflict))
			Expect(commitsOf(ctx, schemaName, blocked.revision+1, blocked.revision+3)).To(Equal(1), "one commit")

			entry, _, err := driver.Get(ctx, "/pods/ns/recreated")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry.ModRevision).To(Equal(blocked.revision + 2))

			nextEvent(watcher)
			Expect(nextEvent(watcher).Type).To(Equal(watch.Deleted))
			Expect(nextEvent(watcher).Type).To(Equal(watch.Added))
			Expect(nextEvent(watcher).Type).To(Equal(watch.Modified))

			list, err := listExact(ctx, store, blocked.revision+1)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(list)).To(Equal([]string{"blocker", "updated"}), "the state inside the group")
		})

	It("gives a refusal of a stored entry its answer at once, before the commit of its group ends",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			driver := open(ctx, client, schemaName)
			write(ctx, driver, "/pods/ns/taken", podValue("taken"), 0)
			installSlowCommit(ctx, schemaName, "late", lateCommit)

			blocker, release := startBlocker(ctx, driver, schemaName)
			late := startWrite(ctx, driver, "/pods/ns/late", podValue("late"), 0)
			refused := startWrite(ctx, driver, "/pods/ns/taken", podValue("taken"), 0)
			release()

			Expect(receive(blocker).err).NotTo(HaveOccurred())
			Expect(receive(refused).err).To(MatchError(sharederrors.ErrConflict))
			Consistently(late).
				WithTimeout(lateCommit*time.Second/4).
				ShouldNot(Receive(), "the commit of the group still runs")
			Expect(receive(late).err).NotTo(HaveOccurred())
		})

	It("gives each write of a failed group the error of the group, and the next revision to the next write",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			driver := open(ctx, client, schemaName)
			installFaults(ctx, schemaName)

			blocker, release := startBlocker(ctx, driver, schemaName)
			first := startWrite(ctx, driver, "/pods/ns/a", podValue("a"), 0)
			refused := startWrite(ctx, driver, "/pods/ns/"+refusedName, podValue(refusedName), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", podValue("b"), 0)
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())

			for _, failed := range []<-chan writeResult{first, refused, second} {
				Expect(receive(failed).err).To(MatchError(ContainSubstring("the trigger of the spec refuses the key")))
			}

			Expect(write(ctx, driver, "/pods/ns/c", podValue("c"), 0)).To(Equal(blocked.revision + 1))
		})

	It("gives each write of a group whose connection ends in its commit the error of the commit: the outcome is "+
		"unknown to the writers",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			driver := open(ctx, client, schemaName)
			installSlowCommit(ctx, schemaName, "lost", lostCommit)

			blocker, release := startBlocker(ctx, driver, schemaName)
			first := startWrite(ctx, driver, "/pods/ns/a", podValue("a"), 0)
			lost := startWrite(ctx, driver, "/pods/ns/lost", podValue("lost"), 0)
			second := startWrite(ctx, driver, "/pods/ns/b", podValue("b"), 0)
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())

			terminate(ctx, committerOf(ctx))

			for _, failed := range []<-chan writeResult{first, lost, second} {
				Expect(receive(failed).err).To(MatchError(ContainSubstring("failed to commit the group")))
			}

			Expect(write(ctx, driver, "/pods/ns/c", podValue("c"), 0)).To(Equal(blocked.revision + 1))
		})

	It("ends a group at the earliest deadline of its writes, with the error for each write, and keeps the commit safe",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			driver := open(ctx, client, schemaName)
			stored := write(ctx, driver, "/pods/ns/held", podValue("held"), 0)
			releaseEntry := holdRows(
				ctx,
				"SELECT key FROM "+table(schemaName, sharedtypes.ObjectsSuffix)+" WHERE key = $1 FOR UPDATE",
				[]byte("/pods/ns/held"),
			)

			blocker, release := startBlocker(ctx, driver, schemaName)
			shortCtx, cancel := context.WithTimeout(ctx, shortDeadline)
			DeferCleanup(cancel)

			patient := startWrite(ctx, driver, "/pods/ns/held", podValue("held"), stored)
			hurried := startWrite(shortCtx, driver, "/pods/ns/short", podValue("short"), 0)
			started := time.Now()
			release()

			blocked := receive(blocker)
			Expect(blocked.err).NotTo(HaveOccurred())
			Expect(receive(patient).err).To(HaveOccurred())
			Expect(time.Since(started)).To(BeNumerically("<", clientTimeout/2), "the group ends early")
			Expect(receive(hurried).err).To(HaveOccurred())

			releaseEntry()
			Expect(write(ctx, driver, "/pods/ns/next", podValue("next"), 0)).To(Equal(blocked.revision + 1))
		})
})
