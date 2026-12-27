package mongodb

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The load of the steady-state run of the retention.
const (
	// steadyRetention is the retention of the steady-state run: the TTL monitor deletes at about the insert rate.
	steadyRetention = time.Minute

	// steadyDuration is the time of the steady-state run: more than four periods of the TTL monitor.
	steadyDuration = 6 * time.Minute

	// sampleInterval is the time between two samples of the steady-state run.
	sampleInterval = 15 * time.Second
)

// historyReports is the resource of the reports of the benchmarks.
var historyReports = schema.GroupResource{Resource: "incidentreports"}

// reportPayload is an annotation of about 1 KiB, the size of a report with its measurements.
var reportPayload = strings.Repeat("x", 1024)

// ttlStatus is the part of serverStatus with the work of the TTL monitor.
type ttlStatus struct {
	// Metrics holds the metrics of the server.
	Metrics struct {
		// TTL holds the work of the TTL monitor.
		TTL struct {
			// DeletedDocuments is the number of the documents that the TTL monitor deleted.
			DeletedDocuments int64 `bson:"deletedDocuments"`

			// Passes is the number of the passes of the TTL monitor.
			Passes int64 `bson:"passes"`
		} `bson:"ttl"`
	} `bson:"metrics"`
}

// reportStore returns a store of the example Pods as reports on the driver, until the end of the spec.
func reportStore(driver *Driver) *mvcc.Store {
	GinkgoHelper()

	store, err := mvcc.New(driver, mvcc.Config{
		Codec:          codec,
		ResourcePrefix: "/incidentreports",
		GroupResource:  historyReports,
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(store.Close)

	return store
}

// createReport creates an example Pod of about the size of a report with a new UUIDv7 name in the store.
func createReport(ctx context.Context, store *mvcc.Store) {
	GinkgoHelper()

	name := uuid.Must(uuid.NewV7()).String()
	report := &example.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Annotations: map[string]string{"example.com/measurements": reportPayload},
		},
	}

	Expect(store.Create(ctx, "/incidentreports/"+name, report, &example.Pod{}, 0)).To(Succeed())
}

// latencyLog collects the latencies of the creates of the writers.
type latencyLog struct {
	// mu guards latencies.
	mu sync.Mutex

	// latencies are the latencies since the last take.
	latencies []time.Duration
}

// add records the latency of one create.
func (l *latencyLog) add(latency time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.latencies = append(l.latencies, latency)
}

// take returns the latencies since the last take, sorted, and clears the log.
func (l *latencyLog) take() []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()

	taken := l.latencies
	l.latencies = nil
	slices.Sort(taken)

	return taken
}

// startCreates starts benchmarkWriters writers that create reports in the store until deadline, into the log.
func startCreates(ctx context.Context, store *mvcc.Store, deadline time.Time, log *latencyLog) *sync.WaitGroup {
	var writers sync.WaitGroup

	for range benchmarkWriters {
		writers.Go(func() {
			defer GinkgoRecover()

			for time.Now().Before(deadline) {
				begin := time.Now()

				createReport(ctx, store)
				log.add(time.Since(begin))
			}
		})
	}

	return &writers
}

// readTTLStatus returns the work of the TTL monitor of the server of the suite.
func readTTLStatus(ctx context.Context) ttlStatus {
	GinkgoHelper()

	var status ttlStatus

	err := server.Admin().
		Database("admin").
		RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).
		Decode(&status)
	Expect(err).NotTo(HaveOccurred())

	return status
}

// The benchmarks of the retention of the history: the TTL index and the deletes of the TTL monitor.
var _ = Describe("The MongoDB driver under a load of the creates of the history", Label("benchmark"), func() {
	DescribeTable("measures the creates per second and their latency through one store",
		func(ctx SpecContext, withTTL bool) {
			database := server.NewDatabase()
			history := History{
				Resource:  historyReports,
				Retention: 4 * 7 * 24 * time.Hour,
				Clock:     clock.RealClock{},
			}

			var (
				driver *Driver
				err    error
			)

			if withTTL {
				driver, err = OpenHistory(ctx, client, database, groupOptions, nil, history)
			} else {
				driver, err = Open(ctx, client, database, historyReports.Resource, groupOptions, nil)
			}

			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(driver.Close)

			log := &latencyLog{}
			startCreates(ctx, reportStore(driver), time.Now().Add(benchmarkDuration), log).Wait()

			latencies := log.take()
			name := fmt.Sprintf("creates of the history through 1 store, %d writers, TTL index %t", benchmarkWriters, withTTL)
			summary := fmt.Sprintf(
				"%.0f creates/s, p50 %s, p99 %s, %d creates",
				float64(len(latencies))/benchmarkDuration.Seconds(),
				percentile(latencies, 50),
				percentile(latencies, 99),
				len(latencies),
			)

			AddReportEntry(name, summary)
			Expect(latencies).NotTo(BeEmpty())
		},
		Entry("with the TTL index", true),
		Entry("without the TTL index", false),
	)

	It("measures the creates while the TTL monitor deletes at about the insert rate, with a retention of one minute",
		func(ctx SpecContext) {
			history := History{
				Resource:  historyReports,
				Retention: steadyRetention,
				Clock:     clock.RealClock{},
			}

			driver, err := OpenHistory(ctx, client, server.NewDatabase(), groupOptions, nil, history)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(driver.Close)

			log := &latencyLog{}
			start := time.Now()
			writers := startCreates(ctx, reportStore(driver), start.Add(steadyDuration), log)
			before := readTTLStatus(ctx)

			var created int

			for elapsed := sampleInterval; elapsed <= steadyDuration; elapsed += sampleInterval {
				time.Sleep(time.Until(start.Add(elapsed)))

				latencies := log.take()
				created += len(latencies)

				stored, err := driver.objects.EstimatedDocumentCount(ctx)
				Expect(err).NotTo(HaveOccurred())

				expiredBefore := time.Now().Add(-steadyRetention)
				expired, err := driver.objects.CountDocuments(
					ctx,
					bson.D{{Key: fieldCreatedAt, Value: bson.D{{Key: "$lt", Value: expiredBefore}}}},
				)
				Expect(err).NotTo(HaveOccurred())

				status := readTTLStatus(ctx)
				AddReportEntry(fmt.Sprintf("at %s", elapsed), fmt.Sprintf(
					"%.0f creates/s, p50 %s, p99 %s, %d created, %d stored, %d expired and stored, "+
						"%d TTL deletes in %d passes",
					float64(len(latencies))/sampleInterval.Seconds(),
					percentile(latencies, 50),
					percentile(latencies, 99),
					created,
					stored,
					expired,
					status.Metrics.TTL.DeletedDocuments-before.Metrics.TTL.DeletedDocuments,
					status.Metrics.TTL.Passes-before.Metrics.TTL.Passes,
				))
			}

			writers.Wait()
		},
	)
})
