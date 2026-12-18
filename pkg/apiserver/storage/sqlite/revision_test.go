package sqlite_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// newStore returns a store of the example Pods over a new SQLite database file, and its driver. It closes both at the
// end of the spec.
func newStore() (*mvcc.Store, mvcc.Driver) {
	GinkgoHelper()

	scheme := runtime.NewScheme()
	Expect(example.AddToScheme(scheme)).To(Succeed())
	Expect(examplev1.AddToScheme(scheme)).To(Succeed())

	d := open(GinkgoT(), filepath.Join(GinkgoT().TempDir(), "storage.db"))

	s, err := mvcc.New(d, mvcc.Config{Codec: serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion),
		NewFunc: func() runtime.Object { return &example.Pod{} }, ResourcePrefix: "/pods/",
		GroupResource: schema.GroupResource{Resource: "pods"}})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(s.Close)

	return s, d
}

// createPods creates the Pods ns/<name>, and returns the resourceVersion of the last one.
func createPods(ctx context.Context, s *mvcc.Store, names ...string) string {
	GinkgoHelper()

	out := &example.Pod{}

	for _, name := range names {
		pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name}}
		Expect(s.Create(ctx, "/pods/ns/"+name, pod, out, 0)).To(Succeed())
	}

	return out.ResourceVersion
}

// listPods lists the Pods with the options, and returns the list.
func listPods(ctx context.Context, s *mvcc.Store, opts storage.ListOptions) *example.PodList {
	GinkgoHelper()

	list := &example.PodList{}
	Expect(s.GetList(ctx, "/pods/", opts, list)).To(Succeed())

	return list
}

// exactAt returns the options of a list of all the Pods at exactly the resourceVersion, with pages of limit Pods for a
// limit above 0.
func exactAt(resourceVersion string, limit int64) storage.ListOptions {
	pred := storage.Everything
	pred.Limit = limit

	return storage.ListOptions{Recursive: true, Predicate: pred, ResourceVersion: resourceVersion,
		ResourceVersionMatch: metav1.ResourceVersionMatchExact}
}

// podNames returns the names of the Pods of a list, in order.
func podNames(list *example.PodList) []string {
	names := []string{}
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

var _ = Describe("The SQLite driver that creates only", func() {
	It("lists exactly at an earlier revision after more creates: the later Pods are not in the list, also over pages",
		func(ctx SpecContext) {
			s, d := newStore()
			revision := createPods(ctx, s, "a", "b", "c")
			createPods(ctx, s, "d", "e")

			Expect(podNames(listPods(ctx, s, exactAt(revision, 0)))).To(Equal([]string{"a", "b", "c"}))

			parsed, err := strconv.ParseInt(revision, 10, 64)
			Expect(err).NotTo(HaveOccurred())

			at, err := d.Range(ctx, mvcc.RangeRequest{Start: "/pods/", Revision: parsed, Limit: 1, Count: true})
			Expect(err).NotTo(HaveOccurred())
			Expect(at.Entries).To(HaveExactElements(HaveField("Key", "/pods/ns/a")))
			Expect([]any{at.More, at.Count}).To(Equal([]any{true, int64(3)}))

			// Each page reads the revision of the first page, also after a create between two pages.
			page := listPods(ctx, s, exactAt(revision, 1))
			names := podNames(page)

			createPods(ctx, s, "f")

			for page.Continue != "" {
				pred := storage.Everything
				pred.Limit, pred.Continue = 1, page.Continue
				page = listPods(ctx, s, storage.ListOptions{Recursive: true, Predicate: pred})
				Expect(page.ResourceVersion).To(Equal(revision))
				names = append(names, podNames(page)...)
			}

			Expect(names).To(Equal([]string{"a", "b", "c"}))
			Expect(podNames(listPods(ctx, s, storage.ListOptions{Recursive: true, Predicate: storage.Everything}))).
				To(Equal([]string{"a", "b", "c", "d", "e", "f"}))
		})

	It("refuses an update and a delete through the store, and changes nothing: each earlier list stays exact",
		func(ctx SpecContext) {
			s, d := newStore()
			first := createPods(ctx, s, "a", "b")
			last := createPods(ctx, s, "c")

			Expect(s.GuaranteedUpdate(ctx, "/pods/ns/a", &example.Pod{}, false, nil, storage.SimpleUpdate(
				func(obj runtime.Object) (runtime.Object, error) {
					pod, ok := obj.(*example.Pod)
					if !ok {
						return nil, fmt.Errorf("not a Pod: %T", obj)
					}

					pod.Labels = map[string]string{"updated": "true"}

					return pod, nil
				}), nil)).To(MatchError(ContainSubstring("the SQLite driver is create-only")))
			Expect(s.Delete(ctx, "/pods/ns/b", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
				storage.DeleteOptions{})).To(MatchError(ContainSubstring("the SQLite driver is create-only")))

			current, err := d.Revision(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(strconv.FormatInt(current, 10)).To(Equal(last))

			stored := &example.Pod{}
			Expect(s.Get(ctx, "/pods/ns/a", storage.GetOptions{}, stored)).To(Succeed())
			Expect(stored.Labels).To(BeEmpty())

			Expect(podNames(listPods(ctx, s, exactAt(first, 0)))).To(Equal([]string{"a", "b"}))
			Expect(podNames(listPods(ctx, s, exactAt(last, 0)))).To(Equal([]string{"a", "b", "c"}))
		})
})
