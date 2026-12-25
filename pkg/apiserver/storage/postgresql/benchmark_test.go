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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The load of the benchmark.
const (
	// benchmarkWriters is the number of the writers, as the stages that write the status of Incidents.
	benchmarkWriters = 16

	// benchmarkDuration is the time of the load.
	benchmarkDuration = 5 * time.Second
)

// reportPayload is an annotation of about 1 KiB, the size of a report with its measurements.
var reportPayload = strings.Repeat("x", 1024)

// statusFields is the field set of a status that a stage applies, as an apply writes it in managedFields.
var statusFields = []byte(`{"f:status":{"f:conditions":{"k:{\"type\":\"Quarantined\"}":{".":{},"f:status":{},` +
	`"f:reason":{},"f:message":{},"f:lastTransitionTime":{}}}}}`)

// Each writer applies the status of its own object again and again: the row lock of the counter limits the throughput.
var _ = Describe("The PostgreSQL driver under a load of status writes", Label("benchmark"), func() {
	DescribeTable("measures the writes per second and their latency",
		func(ctx SpecContext, storeCount int) {
			schemaName := server.NewSchema()
			stores := make([]*mvcc.Store, storeCount)

			for i := range stores {
				stores[i], _ = newStore(ctx, connect(ctx), schemaName)
			}

			for i := range benchmarkWriters {
				createPod(ctx, stores[0], fmt.Sprintf("node-%02d", i))
			}

			var (
				mu        sync.Mutex
				latencies []time.Duration
				wg        sync.WaitGroup
			)

			deadline := time.Now().Add(benchmarkDuration)

			for i := range benchmarkWriters {
				store := stores[i%storeCount]

				wg.Go(func() {
					defer GinkgoRecover()

					var writerLatencies []time.Duration

					for writeNumber := 0; time.Now().Before(deadline); writeNumber++ {
						begin := time.Now()

						applyStatus(ctx, store, fmt.Sprintf("node-%02d", i), fmt.Sprintf("stage-%02d", i), writeNumber)

						writerLatencies = append(writerLatencies, time.Since(begin))
					}

					mu.Lock()

					latencies = append(latencies, writerLatencies...)
					mu.Unlock()
				})
			}

			wg.Wait()
			slices.Sort(latencies)

			name := fmt.Sprintf("status writes through %d store(s), %d writers", storeCount, benchmarkWriters)
			writesPerSecond := float64(len(latencies)) / benchmarkDuration.Seconds()
			summary := fmt.Sprintf(
				"%.0f writes/s, p50 %s, p99 %s, %d writes",
				writesPerSecond,
				percentile(latencies, 50),
				percentile(latencies, 99),
				len(latencies),
			)

			AddReportEntry(name, summary)
			Expect(latencies).NotTo(BeEmpty())
		},
		Entry("through one store", 1),
		Entry("through three stores on separate clients, as three apiservers", 3),
	)
})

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

// applyStatus writes a new status condition of the Pod with the field manager, as a stage applies its status.
func applyStatus(ctx context.Context, store *mvcc.Store, name, manager string, writeNumber int) {
	GinkgoHelper()

	setCondition := func(obj runtime.Object) (runtime.Object, error) {
		pod, ok := obj.(*example.Pod)
		if !ok {
			return nil, fmt.Errorf("not a Pod: %T", obj)
		}

		now := metav1.Now()
		pod.Status.Conditions = []example.PodCondition{
			{
				Type:               "Quarantined",
				Status:             "True",
				Reason:             "Succeeded",
				Message:            fmt.Sprintf("write %d", writeNumber),
				LastTransitionTime: now,
			},
		}
		pod.ManagedFields = []metav1.ManagedFieldsEntry{
			{
				Manager:     manager,
				Operation:   metav1.ManagedFieldsOperationApply,
				APIVersion:  "example.apiserver.k8s.io/v1",
				Time:        &now,
				FieldsType:  "FieldsV1",
				FieldsV1:    &metav1.FieldsV1{Raw: statusFields},
				Subresource: "status",
			},
		}

		return pod, nil
	}

	update := storage.SimpleUpdate(setCondition)

	err := store.GuaranteedUpdate(ctx, "/pods/ns/"+name, &example.Pod{}, false, nil, update, nil)
	Expect(err).NotTo(HaveOccurred())
}

// percentile returns the latency of the percentile percent of the sorted latencies.
func percentile(sorted []time.Duration, percent int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	return sorted[min(len(sorted)*percent/100, len(sorted)-1)]
}
