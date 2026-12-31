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
	It("gives the revisions in the order of the commits while the writers of several apiservers write: a watch from "+
		"the revision of a list in the middle of the writes gets each later write once, in order, with no gap, also "+
		"when it starts after the writes, and no update of the shared Pod is lost",
		func(ctx SpecContext) {
			schemaName := server.NewSchema()
			stores := make([]*mvcc.Store, orderClients)

			for i := range stores {
				stores[i], _ = newStore(ctx, connect(ctx), schemaName)
			}

			sharedRevision := createPod(ctx, stores[0], "shared")

			var (
				mu      sync.Mutex
				written = map[int64]string{}
				wg      sync.WaitGroup
			)

			count := func() int {
				mu.Lock()
				defer mu.Unlock()

				return len(written)
			}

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

			total := 2 * orderWriters * orderCreates
			Eventually(count).Should(BeNumerically(">=", total/4))

			list := &example.PodList{}
			listOptions := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
			Expect(stores[0].GetList(ctx, "/pods/", listOptions, list)).To(Succeed())
			start := revisionOf(list.ResourceVersion)

			Eventually(count).Should(BeNumerically(">=", total/2), "writes between the list and the watch")
			live := watchFrom(ctx, stores[0], start)

			wg.Wait()

			Expect(written).To(HaveLen(total))

			revisions := slices.Sorted(maps.Keys(written))
			last := revisions[len(revisions)-1]
			Expect(revisions[0]).To(Equal(sharedRevision + 1))
			Expect(last).To(Equal(sharedRevision + int64(total)))

			listed := map[string]bool{}
			for i := range list.Items {
				listed[list.Items[i].Name] = true
			}

			late := watchFrom(ctx, stores[0], start)

			for _, watcher := range []watch.Interface{live, late} {
				for expected := start + 1; expected <= last; expected++ {
					event := nextEvent(watcher)
					Expect(event.Type).To(BeElementOf(watch.Added, watch.Modified))
					Expect(event.Object).To(And(
						HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(expected)),
						HaveField("ObjectMeta.Name", written[expected]),
					))
				}
			}

			for revision, name := range written {
				created := name != "shared"
				if created && revision <= start {
					Expect(listed).To(HaveKey(name), "the list misses a write before its revision")
				}

				if created && revision > start {
					Expect(listed).NotTo(HaveKey(name), "the list and the watch both have a write")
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
