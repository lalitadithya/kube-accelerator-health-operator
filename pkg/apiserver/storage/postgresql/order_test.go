package postgresql

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The size of the order test.
const (
	// orderWriters is the number of the writers.
	orderWriters = 12

	// orderClients is the number of the clients, one for each apiserver.
	orderClients = 3

	// orderCreates is the number of the creates of each writer.
	orderCreates = 40
)

// The row lock of the counter must give the revisions in commit order: the spec checks it on the events of a watch.
var _ = Describe("The PostgreSQL driver with the writers of several apiservers", func() {
	It("gives the revisions in the order of the commits: each revision once, with no gap, to a watch of the events "+
		"in order, also to a watch that starts after the writes",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			stores := make([]*mvcc.Store, orderClients)

			for i := range stores {
				stores[i], _ = newStore(ctx, connect(ctx), schemaName)
			}

			createPod(ctx, stores[0], "shared")
			start := listAll(ctx, stores[0])
			live := watchFrom(ctx, stores[0], start)

			var (
				mu      sync.Mutex
				written = map[int64]string{}
				wg      sync.WaitGroup
			)

			for i := range orderWriters {
				store := stores[i%orderClients]

				wg.Go(func() {
					defer GinkgoRecover()

					for j := range orderCreates {
						name := fmt.Sprintf("w%02d-%03d", i, j)
						created := createPod(ctx, store, name)
						updated := incrementShared(ctx, store)

						mu.Lock()
						written[created] = name
						written[updated] = "shared"
						mu.Unlock()
					}
				})
			}

			wg.Wait()

			total := int64(2 * orderWriters * orderCreates)
			Expect(written).To(HaveLen(int(total)))

			revisions := slices.Sorted(maps.Keys(written))
			Expect(revisions[0]).To(Equal(start + 1))
			Expect(revisions[len(revisions)-1]).To(Equal(start + total))

			late := watchFrom(ctx, stores[0], start)

			for _, watcher := range []watch.Interface{live, late} {
				for expected := start + 1; expected <= start+total; expected++ {
					event := nextEvent(watcher)
					Expect(event.Type).To(BeElementOf(watch.Added, watch.Modified))
					Expect(event.Object).To(And(
						HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(expected)),
						HaveField("ObjectMeta.Name", written[expected]),
					))
				}
			}

			shared := &example.Pod{}
			Expect(stores[1].Get(ctx, "/pods/ns/shared", storage.GetOptions{}, shared)).To(Succeed())
			Expect(shared.Labels).To(
				HaveKeyWithValue("count", strconv.Itoa(orderWriters*orderCreates)),
				"an update of the shared Pod is lost",
			)
		})
})

// incrementShared increments the label count of the shared Pod with a compare-and-swap, and returns the revision.
func incrementShared(ctx context.Context, store *mvcc.Store) int64 {
	GinkgoHelper()

	increment := func(obj runtime.Object) (runtime.Object, error) {
		pod, ok := obj.(*example.Pod)
		if !ok {
			return nil, fmt.Errorf("not a Pod: %T", obj)
		}

		count, _ := strconv.Atoi(pod.Labels["count"])
		pod.Labels = map[string]string{"count": strconv.Itoa(count + 1)}

		return pod, nil
	}

	out := &example.Pod{}
	err := store.GuaranteedUpdate(ctx, "/pods/ns/shared", out, false, nil, storage.SimpleUpdate(increment), nil)
	Expect(err).NotTo(HaveOccurred())

	return revisionOf(out.ResourceVersion)
}
