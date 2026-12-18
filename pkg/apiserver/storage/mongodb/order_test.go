package mongodb

import (
	"context"
	"fmt"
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

// The size of the order test: the writers, the clients (one for each apiserver), and the creates of each writer.
const (
	orderWriters = 12
	orderClients = 3
	orderCreates = 40
)

var _ = Describe("The MongoDB driver with the writers of several apiservers", func() {
	// MongoDB does not document that the order of the revisions of the counter is the order of the commits. A
	// transaction that increments the counter before the commit of an earlier increment gets a write conflict. It then
	// starts again with a newer snapshot. This spec checks the result, through the change stream: the stream sends the
	// writes in the order of their commits.
	It("gives the revisions in the order of the commits: each revision once, with no gap, to a watch of the change "+
		"stream in order, also to a watch that starts after the writes",
		func(ctx SpecContext) {
			database := server.NewDatabase()
			stores := make([]*mvcc.Store, orderClients)

			for i := range stores {
				stores[i], _ = newStore(ctx, connect(ctx), database)
			}

			createPod(ctx, stores[0], "shared")
			start := listAll(ctx, stores[0])
			w := watchFrom(ctx, stores[0], start)

			var (
				mu      sync.Mutex
				written = map[int64]string{}
				wg      sync.WaitGroup
			)

			for i := range orderWriters {
				s := stores[i%orderClients]

				wg.Go(func() {
					defer GinkgoRecover()

					for j := range orderCreates {
						name := fmt.Sprintf("w%02d-%03d", i, j)
						revision := createPod(ctx, s, name)
						updated := incrementShared(ctx, s)

						mu.Lock()
						written[revision] = name
						written[updated] = "shared"
						mu.Unlock()
					}
				})
			}

			wg.Wait()

			// Each writer creates its Pods and increments the shared Pod once for each create.
			total := int64(2 * orderWriters * orderCreates)
			Expect(written).To(HaveLen(int(total)))

			revisions := slices.Sorted(func(yield func(int64) bool) {
				for revision := range written {
					if !yield(revision) {
						return
					}
				}
			})
			Expect(revisions[0]).To(Equal(start + 1))
			Expect(revisions[len(revisions)-1]).To(Equal(start + total))

			// A watch that starts after the writes gets them again from the oplog, in the same order.
			late := watchFrom(ctx, stores[0], start)

			for _, watcher := range []watch.Interface{w, late} {
				for i := range total {
					event := nextEvent(watcher)
					Expect(event.Type).To(BeElementOf(watch.Added, watch.Modified))
					Expect(event.Object).To(And(HaveField("ObjectMeta.ResourceVersion", fmt.Sprint(start+1+i)),
						HaveField("ObjectMeta.Name", written[start+1+i])))
				}
			}

			shared := &example.Pod{}
			Expect(stores[1].Get(ctx, "/pods/ns/shared", storage.GetOptions{}, shared)).To(Succeed())
			Expect(shared.Labels).To(HaveKeyWithValue("count", strconv.Itoa(orderWriters*orderCreates)),
				"an update of the shared Pod is lost")
		})
})

// incrementShared increments the label count of the shared Pod with a compare-and-swap, and returns the revision.
// The writers of the other apiservers change the same Pod, so the layer reads it again after a conflict.
func incrementShared(ctx context.Context, s *mvcc.Store) int64 {
	GinkgoHelper()

	out := &example.Pod{}
	Expect(s.GuaranteedUpdate(ctx, "/pods/ns/shared", out, false, nil,
		storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			count, _ := strconv.Atoi(pod.Labels["count"])
			pod.Labels = map[string]string{"count": strconv.Itoa(count + 1)}

			return pod, nil
		}), nil)).To(Succeed())

	return revisionOf(out.ResourceVersion)
}
