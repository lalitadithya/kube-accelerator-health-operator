package mongodb

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The load of the benchmark: the writers, as the stages that write the status of Incidents, and the time of the load.
const (
	benchmarkWriters  = 16
	benchmarkDuration = 5 * time.Second
)

// statusFields is the field set of a status that a stage applies, as an apply writes it in managedFields.
var statusFields = []byte(`{"f:status":{"f:conditions":{"k:{\"type\":\"Quarantined\"}":{".":{},"f:status":{},` +
	`"f:reason":{},"f:message":{},"f:lastTransitionTime":{}}}}}`)

var _ = Describe("The MongoDB driver under a load of status writes", Label("benchmark"), func() {
	// Each writer applies the status of its own object again and again, with its field manager, through the store.
	// Each apply is a read, the update of the status and of managedFields, and a compare-and-swap. Each write takes
	// the counter of the resource, so the counter limits the throughput.
	DescribeTable("measures the writes per second and their latency",
		func(ctx SpecContext, stores int) {
			database := server.NewDatabase()
			all := make([]*mvcc.Store, stores)

			for i := range all {
				all[i], _ = newStore(ctx, connect(ctx), database)
			}

			for i := range benchmarkWriters {
				createPod(ctx, all[0], fmt.Sprintf("node-%02d", i))
			}

			var (
				mu        sync.Mutex
				latencies []time.Duration
				wg        sync.WaitGroup
			)

			deadline := time.Now().Add(benchmarkDuration)

			for i := range benchmarkWriters {
				s := all[i%stores]

				wg.Go(func() {
					defer GinkgoRecover()

					var own []time.Duration

					for n := 0; time.Now().Before(deadline); n++ {
						begin := time.Now()
						applyStatus(ctx, s, fmt.Sprintf("node-%02d", i), fmt.Sprintf("stage-%02d", i), n)
						own = append(own, time.Since(begin))
					}

					mu.Lock()
					latencies = append(latencies, own...)
					mu.Unlock()
				})
			}

			wg.Wait()
			slices.Sort(latencies)

			AddReportEntry(fmt.Sprintf("status writes through %d store(s), %d writers", stores, benchmarkWriters),
				fmt.Sprintf("%.0f writes/s, p50 %s, p99 %s, %d writes",
					float64(len(latencies))/benchmarkDuration.Seconds(), percentile(latencies, 50),
					percentile(latencies, 99), len(latencies)))
			Expect(latencies).NotTo(BeEmpty())
		},
		Entry("through one store", 1),
		Entry("through three stores on separate clients, as three apiservers", 3),
	)
})

// applyStatus writes a new status condition of the Pod with the field manager, as a stage applies the status of its
// Incident.
func applyStatus(ctx context.Context, s *mvcc.Store, name, manager string, n int) {
	GinkgoHelper()

	Expect(s.GuaranteedUpdate(ctx, "/pods/ns/"+name, &example.Pod{}, false, nil,
		storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			now := metav1.Now()
			pod.Status.Conditions = []example.PodCondition{{Type: "Quarantined", Status: "True",
				Reason: "Succeeded", Message: fmt.Sprintf("write %d", n), LastTransitionTime: now}}
			pod.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: manager, Operation: metav1.ManagedFieldsOperationApply,
				APIVersion: "example.apiserver.k8s.io/v1", Time: &now, FieldsType: "FieldsV1",
				FieldsV1: &metav1.FieldsV1{Raw: statusFields}, Subresource: "status"}}

			return pod, nil
		}), nil)).To(Succeed())
}

// percentile returns the latency of the percentile p of the sorted latencies.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	return sorted[min(len(sorted)*p/100, len(sorted)-1)]
}
