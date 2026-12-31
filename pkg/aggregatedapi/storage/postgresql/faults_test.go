package postgresql

import (
	"context"
	"fmt"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// shortTimeout is the timeout of a client that waits for the counter longer than its timeout.
const shortTimeout = time.Second

// faultTrigger is the trigger function of the faults of the specs: it sleeps for the key %[2]s, and fails for %[3]s.
const faultTrigger = `CREATE FUNCTION %[1]s.fault() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.key = convert_to(%[2]s, 'UTF8') THEN
			PERFORM pg_sleep(60);
		END IF;
		IF NEW.key = convert_to(%[3]s, 'UTF8') THEN
			RAISE EXCEPTION 'the trigger of the spec refuses the key';
		END IF;
		RETURN NEW;
	END
	$$`

// installFaults adds the fault trigger to the table of the entries of the history in schemaName, for the two keys.
func installFaults(ctx context.Context, schemaName, slowKey, refusedKey string) {
	GinkgoHelper()

	quotedSchema := pq.QuoteIdentifier(schemaName)
	createFunction := fmt.Sprintf(faultTrigger, quotedSchema, pq.QuoteLiteral(slowKey), pq.QuoteLiteral(refusedKey))
	createTrigger := fmt.Sprintf(
		"CREATE TRIGGER fault BEFORE INSERT ON %s FOR EACH ROW EXECUTE FUNCTION %s.fault()",
		table(schemaName, sharedtypes.ObjectsSuffix),
		quotedSchema,
	)

	for _, statement := range []string{createFunction, createTrigger} {
		_, err := server.Admin().ExecContext(ctx, statement)
		Expect(err).NotTo(HaveOccurred())
	}
}

// sleeperOf returns the process ID of the write in the fault trigger of schemaName, once it sleeps.
func sleeperOf(ctx context.Context, schemaName string) int {
	GinkgoHelper()

	var pid int

	sleeper := "SELECT pid FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND query LIKE '%' || $1 || '%'"

	Eventually(ctx, func() error {
		return server.Admin().
			QueryRowContext(ctx, sleeper, schemaName).
			Scan(&pid)
	}).Should(Succeed())

	return pid
}

// expectNextWrite checks that the next create gets the revision after start, and that the watch sends only it.
func expectNextWrite(ctx context.Context, store *mvcc.Store, watcher watch.Interface, start int64) {
	GinkgoHelper()

	name, revision := createReport(ctx, store, time.Now())
	Expect(revision).To(Equal(start + 1))
	Expect(nextEvent(watcher).Object).To(And(
		HaveField("ObjectMeta.Name", name),
		HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
	))
	Consistently(watcher.ResultChan()).
		WithTimeout(time.Second).
		ShouldNot(Receive())
}

var _ = Describe("The PostgreSQL driver with faults", func() {
	It("ends a write with an error when PostgreSQL ends its connection in its transaction, and gives its revision to "+
		"the next write: no gap",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, _ := newHistory(ctx, client, schemaName)
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			slowKey := reportKey(time.Now())
			installFaults(ctx, schemaName, slowKey, reportKey(time.Now()))

			failed := make(chan error, 1)

			go func() {
				defer GinkgoRecover()

				failed <- tryCreate(ctx, store, slowKey, &example.Pod{})
			}()

			terminate(ctx, sleeperOf(ctx, schemaName))
			Eventually(failed).Should(Receive(HaveOccurred()))

			expectNextWrite(ctx, store, watcher, start)
		})

	It("ends the transaction of a frozen apiserver after its timeout, so that the counter holds no other write",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, _ := newHistory(ctx, client, schemaName)
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			frozenClient, err := Connect(ctx, server.URI, clientOptions(server.SSLMode, shortTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(frozenClient.Close()).To(Succeed()) })

			tx, err := frozenClient.db.BeginTx(ctx, nil)
			Expect(err).NotTo(HaveOccurred())

			holdCreate(ctx, tx, schemaName, reportKey(time.Now()), []byte("{}"))

			expectNextWrite(ctx, store, watcher, start)
			Expect(tx.Commit()).NotTo(Succeed())
		})
})
