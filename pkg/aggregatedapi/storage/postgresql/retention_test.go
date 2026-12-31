package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// specBatch is the batch of the retention in the specs: a backlog of 25 events needs three deletes.
const specBatch = 10

// backlog is the number of the events of the spec of the batches.
const backlog = 25

// deleteCounter is the trigger function that records the number of the rows of each DELETE of the events.
const deleteCounter = `CREATE FUNCTION %[1]s.count_deletes() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		INSERT INTO %[1]s.deletes SELECT count(*) FROM deleted_events;
		RETURN NULL;
	END
	$$`

// countDeletes records the number of the rows of each DELETE statement on the events of the history in schemaName.
func countDeletes(ctx context.Context, schemaName string) {
	GinkgoHelper()

	quotedSchema := pq.QuoteIdentifier(schemaName)
	createTable := "CREATE TABLE " + quotedSchema + ".deletes (rows bigint NOT NULL)"
	createTrigger := fmt.Sprintf(
		"CREATE TRIGGER count_deletes AFTER DELETE ON %s REFERENCING OLD TABLE AS deleted_events "+
			"FOR EACH STATEMENT EXECUTE FUNCTION %s.count_deletes()",
		table(schemaName, eventsSuffix),
		quotedSchema,
	)

	for _, statement := range []string{createTable, fmt.Sprintf(deleteCounter, quotedSchema), createTrigger} {
		_, err := server.Admin().ExecContext(ctx, statement)
		Expect(err).NotTo(HaveOccurred())
	}
}

// oldestEvent returns the revision of the oldest event of the driver, or none.
func oldestEvent(ctx context.Context, driver *Driver) sql.NullInt64 {
	GinkgoHelper()

	var oldest sql.NullInt64

	Expect(server.Admin().QueryRowContext(ctx, "SELECT min(revision) FROM "+driver.events).Scan(&oldest)).To(Succeed())

	return oldest
}

var _ = Describe("The retention of the events of the PostgreSQL driver", func() {
	It("deletes a backlog of more than one batch with deletes of at most one batch each, which each commit",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newHistory(ctx, client, schemaName)
			driver.batch = specBatch

			for range backlog {
				createReport(ctx, store, time.Now())
			}

			countDeletes(ctx, schemaName)
			deleteAllEvents(ctx, driver)

			var largest, total int64

			err := server.Admin().
				QueryRowContext(ctx, "SELECT max(rows), sum(rows) FROM "+pq.QuoteIdentifier(schemaName)+".deletes").
				Scan(&largest, &total)
			Expect(err).NotTo(HaveOccurred())
			Expect(largest).To(BeNumerically("<=", specBatch))
			Expect(total).To(BeEquivalentTo(backlog))
		})

	It("deletes nothing while another replica holds the retention lock of the resource, and deletes after its release",
		func(ctx SpecContext) {
			store, driver := newHistory(ctx, client, server.NewSchema())
			createReport(ctx, store, time.Now())
			createReport(ctx, store, time.Now())

			otherReplica, err := server.Admin().BeginTx(ctx, nil)
			Expect(err).NotTo(HaveOccurred())

			var locked bool

			Expect(otherReplica.QueryRowContext(ctx, statements.RetentionLock, retentionLock, driver.events).Scan(&locked)).
				To(Succeed())
			Expect(locked).To(BeTrue())

			Expect(driver.deleteExpiredEvents(ctx, 0)).To(Succeed())
			Expect(oldestEvent(ctx, driver).Valid).To(BeTrue())

			Expect(otherReplica.Rollback()).To(Succeed())

			deleteAllEvents(ctx, driver)
		})
})
