package postgresql

import (
	"context"
	"fmt"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// shortTimeout is the timeout of a client that waits for the counter longer than its timeout.
const shortTimeout = time.Second

// The names of the Pods of the fault trigger.
const (
	// slowName is the name of a Pod whose create sleeps in its transaction until PostgreSQL ends it.
	slowName = "slow"

	// refusedName is the name of a Pod whose create fails in its transaction.
	refusedName = "refused"
)

// faultTrigger is the trigger function of the faults of the specs: it sleeps for slowName, and fails for refusedName.
const faultTrigger = `CREATE FUNCTION %[1]s.fault() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.key = convert_to('/pods/ns/%[2]s', 'UTF8') THEN
			PERFORM pg_sleep(60);
		END IF;
		IF NEW.key = convert_to('/pods/ns/%[3]s', 'UTF8') THEN
			RAISE EXCEPTION 'the trigger of the spec refuses the key';
		END IF;
		RETURN NEW;
	END
	$$`

// installFaults adds the fault trigger to the table of the entries of the Pods in schemaName.
func installFaults(ctx context.Context, schemaName string) {
	GinkgoHelper()

	quotedSchema := pq.QuoteIdentifier(schemaName)
	createFunction := fmt.Sprintf(faultTrigger, quotedSchema, slowName, refusedName)
	createTrigger := fmt.Sprintf(
		"CREATE TRIGGER fault BEFORE INSERT ON %s FOR EACH ROW EXECUTE FUNCTION %s.fault()",
		table(schemaName, objectsSuffix),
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

// tryCreate creates the Pod ns/name in the store, and returns the error of the create.
func tryCreate(ctx context.Context, store *mvcc.Store, name string) error {
	pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}

	if err := store.Create(ctx, "/pods/ns/"+name, pod, &example.Pod{}, 0); err != nil {
		return fmt.Errorf("failed to create the Pod %s: %w", name, err)
	}

	return nil
}

// expectNextWrite checks that the next create gets the revision after start, and that the watch sends only it.
func expectNextWrite(ctx context.Context, store *mvcc.Store, watcher watch.Interface, start int64) {
	GinkgoHelper()

	Expect(createPod(ctx, store, "next")).To(Equal(start + 1))
	Expect(nextEvent(watcher).Object).To(And(
		HaveField("ObjectMeta.Name", "next"),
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
			store, _ := newStore(ctx, client, schemaName)
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)
			installFaults(ctx, schemaName)

			failed := make(chan error, 1)

			go func() {
				defer GinkgoRecover()

				failed <- tryCreate(ctx, store, slowName)
			}()

			terminate(ctx, sleeperOf(ctx, schemaName))
			Eventually(failed).Should(Receive(HaveOccurred()))

			expectNextWrite(ctx, store, watcher, start)
		})

	It("ends a write with an error when a statement of its transaction fails, and gives its revision to the next "+
		"write: no gap",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, _ := newStore(ctx, client, schemaName)
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)
			installFaults(ctx, schemaName)

			Expect(tryCreate(ctx, store, refusedName)).To(MatchError(ContainSubstring("the trigger of the spec refuses")))

			expectNextWrite(ctx, store, watcher, start)
		})

	It("ends the transaction of a frozen apiserver after its timeout, so that the counter holds no other write",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, _ := newStore(ctx, client, schemaName)
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)

			frozenClient, err := Connect(ctx, server.URI, shortTimeout, ConnectOptions{SSLMode: server.SSLMode})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(frozenClient.Close()).To(Succeed()) })

			frozen := open(ctx, frozenClient, schemaName)

			tx, err := frozenClient.db.BeginTx(ctx, nil)
			Expect(err).NotTo(HaveOccurred())

			_, err = frozen.write(ctx, tx, "/pods/ns/frozen", []byte("{}"), 0)
			Expect(err).NotTo(HaveOccurred())

			expectNextWrite(ctx, store, watcher, start)
			Expect(tx.Commit()).NotTo(Succeed())
		})

	It("ends a write that waits for the counter longer than its timeout with an error, and writes nothing",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)
			start := createPod(ctx, store, "start")
			watcher := watchFrom(ctx, store, start)

			tx, _ := heldWrite(ctx, schemaName, "/pods/ns/held")

			shortClient, err := Connect(ctx, server.URI, shortTimeout, ConnectOptions{SSLMode: server.SSLMode})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(shortClient.Close()).To(Succeed()) })

			waiting, _ := newStore(ctx, shortClient, schemaName)
			Expect(tryCreate(ctx, waiting, "waiting")).To(HaveOccurred())

			Expect(tx.Rollback()).To(Succeed())
			expectNextWrite(ctx, store, watcher, start)

			entry, _, err := driver.Get(ctx, "/pods/ns/waiting")
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(BeNil())
		})
})
