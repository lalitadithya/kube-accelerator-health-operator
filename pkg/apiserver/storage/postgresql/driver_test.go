package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// open opens the driver of the resource pods in schemaName on postgresClient, and closes it at the end of the spec.
func open(ctx context.Context, postgresClient *Client, schemaName string) *Driver {
	GinkgoHelper()

	driver, err := Open(ctx, postgresClient, schemaName, "pods", groupOptions(postgresClient))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// write writes value at key through the driver, and returns the revision.
func write(ctx context.Context, driver *Driver, key string, value []byte, expected int64) int64 {
	GinkgoHelper()

	revision, err := driver.Write(ctx, key, value, expected)
	Expect(err).NotTo(HaveOccurred())

	return revision
}

// heldWrite creates key in a transaction of another process that holds the counter, and returns it and the revision.
func heldWrite(ctx context.Context, schemaName, key string) (*sql.Tx, int64) {
	GinkgoHelper()

	data, err := runtime.Encode(codec, &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "held"}})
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

// listAll lists all the Pods of the store, and returns the revision of the list.
func listAll(ctx context.Context, store *mvcc.Store) int64 {
	GinkgoHelper()

	list := &example.PodList{}
	listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
	Expect(store.GetList(ctx, "/pods/", listOptions, list)).To(Succeed())

	return revisionOf(list.ResourceVersion)
}

// listExact lists all the Pods of the store at exactly revision.
func listExact(ctx context.Context, store *mvcc.Store, revision int64) (*example.PodList, error) {
	list := &example.PodList{}
	listOptions := storage.ListOptions{
		Recursive:            true,
		Predicate:            storage.Everything,
		ResourceVersion:      fmt.Sprint(revision),
		ResourceVersionMatch: metav1.ResourceVersionMatchExact,
	}

	if err := store.GetList(ctx, "/pods/", listOptions, list); err != nil {
		return nil, fmt.Errorf("failed to list the Pods at the revision %d: %w", revision, err)
	}

	return list, nil
}

// watchFrom starts a watch of all the Pods of the store after revision, and stops it at the end of the spec.
func watchFrom(ctx context.Context, store *mvcc.Store, revision int64) watch.Interface {
	GinkgoHelper()

	watcher, err := store.Watch(ctx, "/pods/", storage.ListOptions{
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

// podNames returns the names of the Pods of a list, in order.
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

// table returns the quoted name of a table of the resource pods in schemaName, with its schema.
func table(schemaName, suffix string) string {
	return pq.QuoteIdentifier(schemaName) + "." + pq.QuoteIdentifier("pods"+suffix)
}

var _ = Describe("The PostgreSQL driver in the traps of PostgreSQL", func() {
	It("continues a list from another apiserver at the revision of its first page while it keeps the events, and "+
		"answers 410 with no continue token after the retention deletes them",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)

			for _, name := range []string{"a", "b", "c"} {
				createPod(ctx, store, name)
			}

			predicate := storage.Everything
			predicate.Limit = 1
			firstPage := storage.ListOptions{Recursive: true, Predicate: predicate}

			first := &example.PodList{}
			Expect(store.GetList(ctx, "/pods/", firstPage, first)).To(Succeed())

			Expect(store.Delete(
				ctx,
				"/pods/ns/b",
				&example.Pod{},
				nil,
				storage.ValidateAllObjectFunc,
				nil,
				storage.DeleteOptions{},
			)).To(Succeed())

			for _, name := range []string{"d", "e"} {
				createPod(ctx, store, name)
			}

			other, _ := newStore(ctx, connect(ctx), schemaName)
			predicate.Continue = first.Continue
			predicate.Limit = 10
			nextPage := storage.ListOptions{Recursive: true, Predicate: predicate}

			next := &example.PodList{}
			Expect(other.GetList(ctx, "/pods/", nextPage, next)).To(Succeed())
			Expect(podNames(next)).To(Equal([]string{"b", "c"}))
			Expect(next.ResourceVersion).To(Equal(first.ResourceVersion))

			deleteAllEvents(ctx, driver)

			err := other.GetList(ctx, "/pods/", nextPage, &example.PodList{})
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

			var status apierrors.APIStatus
			Expect(errors.As(err, &status)).To(BeTrue())
			Expect(status.Status().Continue).To(BeEmpty())

			current := listAll(ctx, other)
			list, err := listExact(ctx, other, current)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(list)).To(Equal([]string{"a", "c", "d", "e"}))
		})

	It("reads each older revision exactly from the events, and answers 410 for a revision before the kept events",
		func(ctx SpecContext) {
			store, driver := newStore(ctx, client, server.NewSchema())
			created := createPod(ctx, store, "a")
			listAll(ctx, store)

			updated := &example.Pod{}
			addLabel := storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
				pod, ok := obj.(*example.Pod)
				if !ok {
					return nil, fmt.Errorf("not a Pod: %T", obj)
				}

				pod.Labels = map[string]string{"updated": "true"}

				return pod, nil
			})
			Expect(store.GuaranteedUpdate(ctx, "/pods/ns/a", updated, false, nil, addLabel, nil)).To(Succeed())

			second := createPod(ctx, store, "b")
			deleted := &example.Pod{}
			Expect(store.Delete(
				ctx,
				"/pods/ns/a",
				deleted,
				nil,
				storage.ValidateAllObjectFunc,
				nil,
				storage.DeleteOptions{},
			)).To(Succeed())

			atCreate, err := listExact(ctx, store, created)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(atCreate)).To(Equal([]string{"a"}))
			Expect(atCreate.Items[0].Labels).To(BeEmpty())
			Expect(atCreate.Items[0].ResourceVersion).To(Equal(fmt.Sprint(created)))

			atSecond, err := listExact(ctx, store, second)
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(atSecond)).To(Equal([]string{"a", "b"}))
			Expect(atSecond.Items[0].Labels).To(HaveKeyWithValue("updated", "true"))
			Expect(atSecond.Items[0].ResourceVersion).To(Equal(updated.ResourceVersion))

			atDelete, err := listExact(ctx, store, revisionOf(deleted.ResourceVersion))
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(atDelete)).To(Equal([]string{"b"}))

			deleteAllEvents(ctx, driver)

			_, err = listExact(ctx, store, second)
			Expect(apierrors.IsResourceExpired(err)).To(BeTrue(), "%v", err)

			current, err := listExact(ctx, store, revisionOf(deleted.ResourceVersion))
			Expect(err).NotTo(HaveOccurred())
			Expect(podNames(current)).To(Equal([]string{"b"}))
		})

	It("gives the revision of a rolled-back transaction of another process to the next write, and ends a write that "+
		"waits for the counter longer than its timeout with an error: the stream has no gap",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)
			start := createPod(ctx, store, "first")
			watcher := watchFrom(ctx, store, start)

			tx, held := heldWrite(ctx, schemaName, "/pods/ns/held")
			Expect(held).To(Equal(start + 1))

			shortClient, err := Connect(ctx, server.URI, clientOptions(server.SSLMode, shortTimeout))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(shortClient.Close()).To(Succeed()) })

			impatient, _ := newStore(ctx, shortClient, schemaName)
			Expect(tryCreate(ctx, impatient, "impatient")).To(HaveOccurred(), "the write waits longer than its timeout")

			done := make(chan int64, 1)

			go func() {
				defer GinkgoRecover()

				done <- createPod(ctx, store, "waiting")
			}()

			Consistently(done).
				WithTimeout(time.Second).
				ShouldNot(Receive())
			Expect(tx.Rollback()).To(Succeed())
			Eventually(done).Should(Receive(Equal(start + 1)))

			Expect(nextEvent(watcher).Object).To(And(
				HaveField("ObjectMeta.Name", "waiting"),
				HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1)),
			))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())

			for _, key := range []string{"/pods/ns/held", "/pods/ns/impatient"} {
				entry, _, err := driver.Get(ctx, key)
				Expect(err).NotTo(HaveOccurred())
				Expect(entry).To(BeNil(), key)
			}
		})

	It("refuses a value larger than MaxValueSize with the error of a request that is too large, so the handlers try "+
		"again with no managedFields, and creates, replaces and deletes a value of MaxValueSize",
		func(ctx SpecContext) {
			driver := open(ctx, client, server.NewSchema())

			_, err := driver.Write(ctx, "/pods/ns/large", make([]byte, mvcc.MaxValueSize+1), 0)
			Expect(err).To(MatchError(mvcc.ErrTooLarge))
			Expect(err.Error()).To(Equal("etcdserver: request is too large"))

			created := write(ctx, driver, "/pods/ns/large", make([]byte, mvcc.MaxValueSize), 0)
			updated := write(ctx, driver, "/pods/ns/large", make([]byte, mvcc.MaxValueSize), created)
			write(ctx, driver, "/pods/ns/large", nil, updated)
		})

	It("names the table and the key of a corrupt object in the answer to an unsafe delete: the operator finds the row "+
		"there",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			store, driver := newStore(ctx, client, schemaName)
			write(ctx, driver, "/pods/ns/corrupt", []byte("corrupt"), 0)

			deleteOptions := storage.DeleteOptions{ExpectTransformOrDecodeError: true}

			err := store.Delete(ctx, "/pods/ns/corrupt", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil, deleteOptions)
			Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring(
				`the document of the key "/pods/ns/corrupt" (the key '\x2f706f64732f6e732f636f7272757074' in the `+
					`PostgreSQL table %s)`,
				table(schemaName, sharedtypes.ObjectsSuffix),
			)))

			var value []byte

			query := `SELECT value FROM ` + table(schemaName, sharedtypes.ObjectsSuffix) +
				` WHERE key = '\x2f706f64732f6e732f636f7272757074'`

			err = server.Admin().
				QueryRowContext(ctx, query).
				Scan(&value)
			Expect(err).NotTo(HaveOccurred())
			Expect(value).To(Equal([]byte("corrupt")))
		})

	It("opens a resource in several processes at the same time: one counter", func(ctx SpecContext) {
		schemaName := server.NewSchema()
		drivers := make([]*Driver, 4)
		errs := make([]error, len(drivers))

		var wg sync.WaitGroup

		for i := range drivers {
			processClient := connect(ctx)

			wg.Go(func() {
				drivers[i], errs[i] = Open(ctx, processClient, schemaName, "pods", groupOptions(processClient))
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
