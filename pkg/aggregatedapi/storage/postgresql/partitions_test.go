package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"path"
	"slices"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/utils/clock"
	testingclock "k8s.io/utils/clock/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// historyPrefix is the resource prefix of the history of the specs, as the generic registry gives it.
const historyPrefix = "/incidentreports"

// historyRetention is the retention of the history of the specs: four weeks.
const historyRetention = 4 * 7 * 24 * time.Hour

// thursday is the time of the clock of the specs at their start: in the week that starts on Monday 2026-12-21.
var thursday = time.Date(2026, time.December, 24, 12, 0, 0, 0, time.UTC)

// historyResource is the resource of the history of the specs.
var historyResource = schema.GroupResource{Group: "accelerator-health.node.x-k8s.io", Resource: "incidentreports"}

// reportKey returns the key of a report of the history whose UUIDv7 name has the time at.
func reportKey(at time.Time) string {
	name := uuid.Must(uuid.NewRandom())
	milliseconds := at.UnixMilli()

	for place := range 6 {
		name[place] = byte(milliseconds >> (8 * (5 - place)))
	}

	name[6] = 0x70 | name[6]&0x0f

	return historyPrefix + "/" + name.String()
}

// openHistory opens the driver of the history in a new schema with the clock, until the end of the spec.
func openHistory(ctx context.Context, historyClock clock.PassiveClock) *Driver {
	GinkgoHelper()

	return openHistoryIn(ctx, client, server.NewSchema(), historyClock)
}

// openHistoryIn opens the driver of the history in schemaName on postgresClient with the clock, until the spec ends.
func openHistoryIn(
	ctx context.Context,
	postgresClient *Client,
	schemaName string,
	historyClock clock.PassiveClock,
) *Driver {
	GinkgoHelper()

	driver, err := tryOpenHistory(ctx, postgresClient, schemaName, historyClock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(driver.Close)

	return driver
}

// tryOpenHistory opens the driver of the history in schemaName on postgresClient with the clock, and returns the error.
func tryOpenHistory(
	ctx context.Context,
	postgresClient *Client,
	schemaName string,
	historyClock clock.PassiveClock,
) (*Driver, error) {
	history := History{
		Retention: historyRetention,
		Clock:     historyClock,
	}

	return OpenHistory(
		ctx,
		postgresClient,
		schemaName,
		historyResource.Resource,
		historyPrefix,
		groupOptions(postgresClient),
		history,
	)
}

// newHistoryStore returns a store of the example Pods on the driver of the history, until the end of the spec.
func newHistoryStore(driver *Driver) *mvcc.Store {
	GinkgoHelper()

	store := mvcc.New(driver, mvcc.Config{
		Codec:          codec,
		ResourcePrefix: historyPrefix,
		GroupResource:  historyResource,
	})
	DeferCleanup(store.Close)

	return store
}

// createReport creates an example Pod as the report of the time at in the store, and returns its name and revision.
func createReport(ctx context.Context, store *mvcc.Store, at time.Time) (string, int64) {
	GinkgoHelper()

	key := reportKey(at)

	return path.Base(key), createAt(ctx, store, key)
}

// createAt creates an example Pod as the report at key in the store, and returns its revision.
func createAt(ctx context.Context, store *mvcc.Store, key string) int64 {
	GinkgoHelper()

	out := &example.Pod{}
	Expect(tryCreate(ctx, store, key, out)).To(Succeed())

	return revisionOf(out.ResourceVersion)
}

// tryCreate creates an example Pod as the report at key in the store, into out, and returns the error of the create.
func tryCreate(ctx context.Context, store *mvcc.Store, key string, out *example.Pod) error {
	in := &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: path.Base(key)}}

	if err := store.Create(ctx, key, in, out, 0); err != nil {
		return fmt.Errorf("failed to create the report %s: %w", key, err)
	}

	return nil
}

// partitionNames returns the names of the partitions of the table of the entries of the driver, in order.
func partitionNames(ctx context.Context, driver *Driver) []string {
	GinkgoHelper()

	rows, err := server.Admin().QueryContext(
		ctx,
		"SELECT partitions.relname FROM pg_inherits "+
			"JOIN pg_class AS partitions ON partitions.oid = pg_inherits.inhrelid "+
			"WHERE pg_inherits.inhparent = to_regclass($1) ORDER BY partitions.relname",
		driver.objects,
	)
	Expect(err).NotTo(HaveOccurred())

	defer func() { Expect(rows.Close()).To(Succeed()) }()

	var names []string

	for rows.Next() {
		var name string

		Expect(rows.Scan(&name)).To(Succeed())

		names = append(names, name)
	}

	Expect(rows.Err()).NotTo(HaveOccurred())

	return names
}

// weekNames returns the names of the partitions of the history of the specs for the weeks that start on the dates.
func weekNames(dates ...string) []string {
	names := make([]string, 0, len(dates))

	for _, date := range dates {
		names = append(names, "incidentreports_objects_"+date)
	}

	return names
}

// lockWaits returns the number of the lock requests on the table of the entries of the driver that wait.
func lockWaits(ctx context.Context, driver *Driver) int {
	GinkgoHelper()

	var waits int

	waitingLocks := "SELECT count(*) FROM pg_locks WHERE relation = to_regclass($1) AND NOT granted"
	err := server.Admin().
		QueryRowContext(ctx, waitingLocks, driver.objects).
		Scan(&waits)
	Expect(err).NotTo(HaveOccurred())

	return waits
}

// storedKeys returns the keys of all the entries of the driver at the current revision, in the order of the read.
func storedKeys(ctx context.Context, driver *Driver) []string {
	GinkgoHelper()

	response, err := driver.Range(ctx, mvcc.RangeRequest{Start: historyPrefix + "/"})
	Expect(err).NotTo(HaveOccurred())

	keys := make([]string, 0, len(response.Entries))

	for _, entry := range response.Entries {
		keys = append(keys, entry.Key)
	}

	return keys
}

var _ = Describe("The weekly partitions of the history in the PostgreSQL driver", func() {
	It("keep the weeks from the clock to two weeks ahead, and drop a week only when its newest entry is older than "+
		"the retention, with no event",
		func(ctx SpecContext) {
			historyClock := testingclock.NewFakePassiveClock(thursday)
			driver := openHistory(ctx, historyClock)
			Expect(partitionNames(ctx, driver)).To(Equal(weekNames("20261221", "20261228", "20270104")))

			key := reportKey(thursday)
			revision, err := driver.Write(ctx, key, []byte("report"), 0)
			Expect(err).NotTo(HaveOccurred())

			historyClock.SetTime(time.Date(2027, time.January, 24, 12, 0, 0, 0, time.UTC))
			Expect(driver.rotatePartitions(ctx)).To(Succeed())
			Expect(partitionNames(ctx, driver)).To(Equal(weekNames(
				"20261221",
				"20261228",
				"20270104",
				"20270118",
				"20270125",
				"20270201",
			)))

			entry, _, err := driver.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).NotTo(BeNil(), "the newest entry of the week of the report is 27 days old")

			historyClock.SetTime(time.Date(2027, time.January, 26, 12, 0, 0, 0, time.UTC))
			Expect(driver.rotatePartitions(ctx)).To(Succeed())
			Expect(partitionNames(ctx, driver)).To(Equal(weekNames(
				"20261228",
				"20270104",
				"20270118",
				"20270125",
				"20270201",
				"20270208",
			)))

			entry, current, err := driver.Get(ctx, key)
			Expect(err).NotTo(HaveOccurred())
			Expect(entry).To(BeNil(), "the drop of the week deletes the report")
			Expect(current).To(Equal(revision), "the drop writes no event")
		},
	)

	It("give up a create that waits longer than the lock timeout behind a long read, and hold a write of a report "+
		"only as long",
		func(ctx SpecContext) {
			historyClock := testingclock.NewFakePassiveClock(thursday)
			driver := openHistory(ctx, historyClock)

			longRead, err := server.Admin().BeginTx(ctx, nil)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() {
				if err := longRead.Rollback(); err != nil {
					Expect(err).To(MatchError(sql.ErrTxDone))
				}
			})

			_, err = longRead.ExecContext(ctx, "LOCK TABLE "+driver.objects+" IN ACCESS SHARE MODE")
			Expect(err).NotTo(HaveOccurred())

			historyClock.SetTime(thursday.AddDate(0, 0, 7))

			rotation := make(chan error, 1)

			go func() {
				defer GinkgoRecover()

				rotation <- driver.rotatePartitions(ctx)
			}()

			Eventually(func() int { return lockWaits(ctx, driver) }).
				WithContext(ctx).
				Should(Equal(1), "the create of the next week waits for the lock of the table")

			writeStart := time.Now()
			_, err = driver.Write(ctx, reportKey(thursday), []byte("report"), 0)
			Expect(err).NotTo(HaveOccurred())
			Expect(time.Since(writeStart)).To(BeNumerically("<", partitionLockTimeout+time.Second))

			Expect(<-rotation).To(MatchError(ContainSubstring("lock timeout")))

			Expect(longRead.Rollback()).To(Succeed())
			Expect(driver.rotatePartitions(ctx)).To(Succeed())
			Expect(partitionNames(ctx, driver)).To(ContainElement("incidentreports_objects_20270111"))
		},
	)

	It("keep a watch of the history across the drop of a week, which sends no event: a list no longer has its reports",
		func(ctx SpecContext) {
			historyClock := testingclock.NewFakePassiveClock(thursday)
			driver := openHistory(ctx, historyClock)
			store := newHistoryStore(driver)

			_, created := createReport(ctx, store, thursday)

			watcher, err := store.Watch(ctx, historyPrefix+"/", storage.ListOptions{
				ResourceVersion: fmt.Sprint(created),
				Recursive:       true,
				Predicate:       storage.Everything,
			})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(watcher.Stop)

			historyClock.SetTime(time.Date(2027, time.January, 26, 12, 0, 0, 0, time.UTC))
			Expect(driver.rotatePartitions(ctx)).To(Succeed())
			Expect(partitionNames(ctx, driver)).NotTo(ContainElement("incidentreports_objects_20261221"))

			kept, _ := createReport(ctx, store, historyClock.Now())

			event := nextEvent(watcher)
			Expect(event.Type).To(Equal(watch.Added), "%v", event.Object)
			Expect(event.Object).To(HaveField("ObjectMeta.Name", kept))
			Consistently(watcher.ResultChan()).
				WithTimeout(time.Second).
				ShouldNot(Receive())

			list := &example.PodList{}
			listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
			Expect(store.GetList(ctx, historyPrefix+"/", listOptions, list)).To(Succeed())
			Expect(podNames(list)).To(Equal([]string{kept}))
		},
	)

	It("read a page at an older revision: the entries created up to it",
		func(ctx SpecContext) {
			driver := openHistory(ctx, testingclock.NewFakePassiveClock(thursday))
			keys := map[int64]string{}

			for range 4 {
				key := reportKey(thursday)
				revision, err := driver.Write(ctx, key, []byte("report"), 0)
				Expect(err).NotTo(HaveOccurred())

				keys[revision] = key
			}

			older := slices.Sorted(maps.Keys(keys))[1]
			page, err := driver.Range(ctx, mvcc.RangeRequest{Start: historyPrefix + "/", Revision: older})
			Expect(err).NotTo(HaveOccurred())
			Expect(page.Revision).To(Equal(older))
			Expect(page.Entries).To(ConsistOf(
				HaveField("Key", keys[older-1]),
				HaveField("Key", keys[older]),
			))
		},
	)

	It("list the reports of three weeks in the order of their names, which is the order of their times",
		func(ctx SpecContext) {
			driver := openHistory(ctx, testingclock.NewFakePassiveClock(thursday))
			times := []time.Time{thursday.AddDate(0, 0, 14), thursday, thursday.AddDate(0, 0, 7)}
			keys := map[time.Time]string{}

			for _, at := range times {
				keys[at] = reportKey(at)
				_, err := driver.Write(ctx, keys[at], []byte("report"), 0)
				Expect(err).NotTo(HaveOccurred())
			}

			Expect(storedKeys(ctx, driver)).To(Equal([]string{
				keys[thursday],
				keys[thursday.AddDate(0, 0, 7)],
				keys[thursday.AddDate(0, 0, 14)],
			}))
		},
	)

	It("estimate the entries of the history from the statistics of its partitions, with no scan",
		func(ctx SpecContext) {
			driver := openHistory(ctx, testingclock.NewFakePassiveClock(thursday))

			for _, at := range []time.Time{thursday, thursday, thursday.AddDate(0, 0, 7)} {
				_, err := driver.Write(ctx, reportKey(at), []byte("report"), 0)
				Expect(err).NotTo(HaveOccurred())
			}

			estimate := func(g Gomega) int64 {
				count, err := driver.EstimatedCount(ctx)
				g.Expect(err).NotTo(HaveOccurred())

				return count
			}

			Eventually(estimate).
				WithContext(ctx).
				WithTimeout(clientTimeout*5).
				Should(BeEquivalentTo(3), "the statistics of PostgreSQL count the rows within a second")
		},
	)

})
