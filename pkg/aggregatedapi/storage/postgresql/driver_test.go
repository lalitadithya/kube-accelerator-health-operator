package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"sync"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// write creates value at key through the driver, and returns the revision.
func write(ctx context.Context, driver *Driver, key string, value []byte) int64 {
	GinkgoHelper()

	revision, err := driver.Write(ctx, key, value, 0)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// heldWrite creates key in a transaction of another process that holds the counter, and returns it and the revision.
func heldWrite(ctx context.Context, schemaName, key string) (*sql.Tx, int64) {
	GinkgoHelper()

	data, err := runtime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: path.Base(key)}})
	Expect(err).NotTo(HaveOccurred())

	tx, err := connect(ctx).db.BeginTx(ctx, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(rollback, tx)

	return tx, holdCreate(ctx, tx, schemaName, key, data)
}

// holdCreate increments the counter of schemaName and inserts the entry of key in tx, as a create, with no event.
func holdCreate(ctx context.Context, tx *sql.Tx, schemaName, key string, data []byte) int64 {
	GinkgoHelper()

	var revision int64

	increment := "UPDATE " + table(schemaName, sharedtypes.MetaSuffix) + " SET revision = revision + 1 RETURNING revision"
	Expect(tx.QueryRowContext(ctx, increment).Scan(&revision)).To(Succeed())

	insert := "INSERT INTO " + table(schemaName, sharedtypes.ObjectsSuffix) +
		" (key, value, mod_revision) VALUES ($1, $2, $3)"
	_, err := tx.ExecContext(ctx, insert, []byte(key), data, revision)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// watchFrom starts a watch of all the reports of the store after revision, and stops it at the end of the spec.
func watchFrom(ctx context.Context, store *mvcc.Store, revision int64) watch.Interface {
	GinkgoHelper()

	watcher, err := store.Watch(ctx, historyPrefix+"/", storage.ListOptions{
		ResourceVersion: fmt.Sprint(revision),
		Recursive:       true,
		Predicate:       storage.Everything,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(watcher.Stop)

	return watcher
}

// nextEvent returns the next event of the watch.
func nextEvent(watcher watch.Interface) watch.Event {
	GinkgoHelper()

	var event watch.Event
	Eventually(watcher.ResultChan()).Should(Receive(&event))

	return event
}

// podNames returns the names of the reports of a list, in order.
func podNames(list *example.PodList) []string {
	names := []string{}
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

// deleteAllEvents deletes each event of the driver as the retention does, and tries again while its lock is taken.
func deleteAllEvents(ctx context.Context, driver *Driver) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		g.Expect(driver.deleteExpiredEvents(ctx, 0)).To(Succeed())
		g.Expect(oldestEvent(ctx, driver).Valid).To(BeFalse())
	}).WithTimeout(eventuallyTimeout).Should(Succeed())
}

// table returns the quoted name of a table of the history in schemaName, with its schema.
func table(schemaName, suffix string) string {
	return pq.QuoteIdentifier(schemaName) + "." + pq.QuoteIdentifier(historyResource.Resource+suffix)
}

var _ = Describe("The PostgreSQL driver in the traps of PostgreSQL", func() {
	It("gives the revision of a rolled-back transaction of another process to the next write, and ends a write that "+
		"waits for the counter longer than its timeout with an error: the stream has no gap",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newHistory(ctx, client, schemaName)
			_, start := createReport(ctx, store, time.Now())
			watcher := watchFrom(ctx, store, start)

			heldKey := reportKey(time.Now())
			tx, held := heldWrite(ctx, schemaName, heldKey)
			Expect(held).To(Equal(start + 1))

			shortClient, err := Connect(ctx, server.URI, clientOptions(server.SSLMode, shortTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(shortClient.Close()).To(Succeed()) })

			impatient, _ := newHistory(ctx, shortClient, schemaName)
			impatientKey := reportKey(time.Now())
			Expect(tryCreate(ctx, impatient, impatientKey, &example.Pod{})).
				To(HaveOccurred(), "the write waits longer than its timeout")

			waitingKey := reportKey(time.Now())
			done := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				done <- createAt(ctx, store, waitingKey)
			}()

			Consistently(done).
				WithTimeout(time.Second).
				ShouldNot(Receive())
			Expect(tx.Rollback()).To(Succeed())
			Eventually(done).Should(Receive(Equal(start + 1)))

			Expect(nextEvent(watcher).Object).To(And(
				HaveField("ObjectMeta.Name", path.Base(waitingKey)),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
			))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())

			for _, key := range []string{heldKey, impatientKey} {
				entry, _, err := driver.Get(ctx, key)
				Expect(err).NotTo(HaveOccurred())
				Expect(entry).To(BeNil(), key)
			}
		})

	It("refuses a value larger than MaxValueSize with the error of a request that is too large, so the handlers try "+
		"again with no managedFields, and creates a value of MaxValueSize",
		func(ctx SpecContext) {
			driver := openHistoryIn(ctx, client, server.NewSchema(), clock.RealClock{})

			_, err := driver.Write(ctx, reportKey(time.Now()), make([]byte, mvcc.MaxValueSize+1), 0)
			Expect(err).To(MatchError(mvcc.ErrTooLarge))
			Expect(err.Error()).To(Equal("etcdserver: request is too large"))

			write(ctx, driver, reportKey(time.Now()), make([]byte, mvcc.MaxValueSize))
		})

	It("opens the history in several processes at the same time: one counter", func(ctx SpecContext) {
		schemaName := server.NewSchema()
		drivers := make([]*Driver, 4)
		errs := make([]error, len(drivers))

		var wg sync.WaitGroup

		for i := range drivers {
			processClient := connect(ctx)

			wg.Go(func() {
				drivers[i], errs[i] = tryOpenHistory(ctx, processClient, schemaName, clock.RealClock{})
			})
		}

		wg.Wait()

		for i, driver := range drivers {
			Expect(errs[i]).NotTo(HaveOccurred())
			DeferCleanup(driver.Close)
		}

		for _, driver := range drivers {
			Expect(driver.Revision(ctx)).To(BeEquivalentTo(1))
		}
	})
})
