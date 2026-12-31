package postgresql

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// The load of the benchmark.
const (
	// benchmarkWriters is the number of the writers, as the replicas that create the reports of their calls.
	benchmarkWriters = 16

	// benchmarkDuration is the time of the load.
	benchmarkDuration = 5 * time.Second
)

// reportPayload is an annotation of about 1 KiB, the size of a report with its measurements.
var reportPayload = strings.Repeat("x", 1024)

// Each writer creates new reports in the history: each create goes into the partition of the current week.
var _ = Describe("The PostgreSQL driver under a load of the creates of the history", Label("benchmark"), func() {
	It("measures the creates per second and their latency in the weekly partitions, through one store",
		func(ctx SpecContext) {
			store := newHistoryStore(openHistory(ctx, clock.RealClock{}))

			var (
				mu        sync.Mutex
				latencies []time.Duration
				wg        sync.WaitGroup
			)

			deadline := time.Now().Add(benchmarkDuration)

			for range benchmarkWriters {
				wg.Go(func() {
					defer GinkgoRecover()

					var writerLatencies []time.Duration

					for time.Now().Before(deadline) {
						begin := time.Now()

						createReportOf(ctx, store, reportKey(begin))

						writerLatencies = append(writerLatencies, time.Since(begin))
					}

					mu.Lock()

					latencies = append(latencies, writerLatencies...)
					mu.Unlock()
				})
			}

			wg.Wait()
			slices.Sort(latencies)

			name := fmt.Sprintf("creates of the history through 1 store, %d writers", benchmarkWriters)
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
	)
})

// createReportOf creates an example Pod of about the size of a report at the key in the store.
func createReportOf(ctx context.Context, store *mvcc.Store, key string) {
	GinkgoHelper()

	report := &example.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        path.Base(key),
			Annotations: map[string]string{"example.com/measurements": reportPayload},
		},
	}

	Expect(store.Create(ctx, key, report, &example.Pod{}, 0)).To(Succeed())
}

// percentile returns the latency of the percentile percent of the sorted latencies.
func percentile(sorted []time.Duration, percent int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	return sorted[min(len(sorted)*percent/100, len(sorted)-1)]
}
