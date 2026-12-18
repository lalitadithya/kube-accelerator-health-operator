package conformance

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// describeTraps adds the specs of the traps of a storage on a database, from the bugs of kine, k8s-dqlite and the
// stores of NVSentinel. They check the pages of a list after writes, the ends of a key range, and an aborted write.
// They check the refusal of a TTL and of an unsafe delete, and a list over an object that does not decode.
func describeTraps(options Options) {
	ginkgo.Describe("in the traps of a storage on a database", func() {
		var e *env

		ginkgo.BeforeEach(func() {
			e = newEnv(ginkgo.GinkgoT(), options)
		})

		traps := []struct {
			name string
			run  func(ctx context.Context, e *env)
		}{
			{name: "reads a continue token after a write at the revision of the first page: the pages give one list",
				run: continueAfterWrite},
			{name: "keeps one list when writes come between its internal pages: a selector and a limit over many " +
				"objects", run: writesDuringList},
			{name: "orders the keys by their bytes, and keeps the keys at the ends of a prefix out of its range",
				run: keyOrder},
			{name: "allocates no revision for a write that fails its compare, and writes nothing", run: abortedWrite},
			{name: "refuses a create and an update with a TTL, and writes nothing", run: ttlRefused},
			{name: "refuses an unsafe delete: a healthy object gets InvalidObj, and the objects and the revision stay",
				run: unsafeDeleteRefused},
			{name: "ends a list at an object that does not decode with an error, never with a short list",
				run: corruptList},
		}

		for _, trap := range traps {
			ginkgo.It(trap.name, func(ctx ginkgo.SpecContext) { trap.run(ctx, e) })
		}
	})
}

// continueAfterWrite checks the continue tokens of a list with a write before each page. Each page reads the revision
// of the first page, so the pages give the list as it was then.
func continueAfterWrite(ctx context.Context, e *env) {
	for _, name := range []string{"a", "b", "c"} {
		e.create(ctx, "ns", name, nil)
	}

	page := e.list(ctx, storage.ListOptions{Recursive: true, Predicate: limit(1)})
	names := podNames(page)

	for i := 0; page.Continue != ""; i++ {
		e.create(ctx, "ns", "later-"+strconv.Itoa(i), nil)

		next := e.list(ctx, storage.ListOptions{Recursive: true, Predicate: limit(1, page.Continue)})
		gomega.Expect(next.ResourceVersion).To(gomega.Equal(page.ResourceVersion))

		names = append(names, podNames(next)...)
		page = next
	}

	gomega.Expect(names).To(gomega.Equal([]string{"a", "b", "c"}))
}

// writesDuringList checks a list with a selector and a limit that reads many internal pages, with a write after each
// page. The selector drops most objects, so the store reads larger pages until the list has its limit.
func writesDuringList(ctx context.Context, e *env) {
	var want []string

	selected := labels.Set{"selected": "true"}

	for i := range 60 {
		name := fmt.Sprintf("pod-%02d", i)

		var podLabels labels.Set
		if i%6 == 0 {
			podLabels = selected

			want = append(want, name)
		}

		e.create(ctx, "ns", name, podLabels)
	}

	var writes atomic.Int32

	restore := e.driver.setHook(func(ctx context.Context, _ []mvcc.Entry) error {
		e.create(ctx, "ns", fmt.Sprintf("pod-%02d-later", writes.Add(1)), selected)

		return nil
	})
	defer restore()

	pred := limit(2)
	pred.Label = labels.SelectorFromSet(selected)
	pred.GetAttrs = func(obj runtime.Object) (labels.Set, fields.Set, error) {
		p, ok := obj.(*example.Pod)
		if !ok {
			return nil, nil, fmt.Errorf("not a Pod: %T", obj)
		}

		return p.Labels, nil, nil
	}

	var (
		names    []string
		revision string
	)

	for {
		page := &example.PodList{}
		gomega.Expect(e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true, Predicate: pred},
			page)).To(gomega.Succeed())

		if revision == "" {
			revision = page.ResourceVersion
		}

		gomega.Expect(page.ResourceVersion).To(gomega.Equal(revision))
		names = append(names, podNames(page)...)

		if pred.Continue = page.Continue; pred.Continue == "" {
			break
		}
	}

	gomega.Expect(names).To(gomega.Equal(want))
	gomega.Expect(writes.Load()).To(gomega.BeNumerically(">", 5), "the list reads several internal pages")
}

// keyOrder checks the byte order of the keys, and the ends of a key range.
func keyOrder(ctx context.Context, e *env) {
	// The driver has keys next to the prefix: the prefix with no slash, and the first key after the prefix.
	// They do not decode, so a list that reads one fails.
	for _, outside := range []string{"/pods", "/pods0", "/pods\xff", "/pod"} {
		_, err := e.driver.Write(ctx, outside, []byte("outside"), 0)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}

	for _, name := range []string{"b", "a\u00e9", "a", nestedName, "a\u4e16", "aa", "a\U0001F600"} {
		e.create(ctx, "utf8", name, nil)
	}

	// A name of an object is JSON, so the keys that are not UTF-8 hold objects with other names.
	e.raw(ctx, "/pods/raw/a\xff\xff", "ffff")
	e.raw(ctx, "/pods/raw/a\xff", "ff")
	e.raw(ctx, "/pods/raw/a", "a")
	e.raw(ctx, "/pods/raw/a\x7f", "7f")

	all := e.list(ctx, storage.ListOptions{Recursive: true, Predicate: storage.Everything})
	gomega.Expect(podNames(all)).To(gomega.Equal([]string{"a", "7f", "ff", "ffff", "a", nestedName, "aa",
		"a\u00e9", "a\u4e16", "a\U0001F600", "b"}))

	// A recursive key is a directory: the list of utf8/a has utf8/a/b, and not utf8/aa.
	dir := &example.PodList{}
	gomega.Expect(e.store.GetList(ctx, resourcePrefix+"utf8/a", storage.ListOptions{Recursive: true,
		Predicate: storage.Everything}, dir)).To(gomega.Succeed())
	gomega.Expect(podNames(dir)).To(gomega.Equal([]string{nestedName}))

	// The pages of a list go over the keys with high bytes in UTF-8. A continue token is JSON too.
	var pages []string

	for token := ""; ; {
		page := &example.PodList{}
		gomega.Expect(e.store.GetList(ctx, resourcePrefix+"utf8", storage.ListOptions{Recursive: true,
			Predicate: limit(1, token)}, page)).To(gomega.Succeed())
		pages = append(pages, podNames(page)...)

		if token = page.Continue; token == "" {
			break
		}
	}

	gomega.Expect(pages).To(gomega.Equal([]string{"a", nestedName, "aa", "a\u00e9", "a\u4e16", "a\U0001F600", "b"}))

	stats, err := e.store.Stats(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(stats.ObjectCount).To(gomega.BeEquivalentTo(11))
}

// abortedWrite checks that a write that fails its compare or has no value writes nothing, and takes no revision. For a
// driver that does not create only, it also checks an update and a delete.
func abortedWrite(ctx context.Context, e *env) {
	before := e.current(ctx)

	// A nil value with the expected revision 0 is a create with no value, not a delete of a key that does not exist.
	_, err := e.driver.Write(ctx, keyA, nil, 0)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("a create needs a value")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))

	created, err := e.driver.Write(ctx, keyA, []byte("1"), 0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(created).To(gomega.Equal(before + 1))

	_, err = e.driver.Write(ctx, keyA, []byte("2"), 0)
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	entry, _, err := e.driver.Get(ctx, keyA)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).To(gomega.Equal(&mvcc.Entry{Key: keyA, Value: []byte("1"), ModRevision: created,
		CreateRevision: created}))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(created))

	if e.options.CreateOnly {
		return
	}

	_, err = e.driver.Write(ctx, keyA, []byte("2"), created+1)
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	_, err = e.driver.Write(ctx, "/pods/ns/missing", nil, created)
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	updated, err := e.driver.Write(ctx, keyA, []byte("2"), created)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deleted, err := e.driver.Write(ctx, keyA, nil, updated)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect([]int64{updated, deleted}).To(gomega.Equal([]int64{created + 1, created + 2}))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(deleted))
}

// ttlRefused checks that the store refuses a TTL: a create or an update with one fails, and takes no revision. With
// no error, an object with a TTL would never expire.
func ttlRefused(ctx context.Context, e *env) {
	before := e.current(ctx)

	gomega.Expect(e.store.Create(ctx, "/pods/ns/expiring", pod("ns", "expiring"), &example.Pod{}, 1)).
		To(gomega.MatchError(gomega.ContainSubstring("TTL")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))
	gomega.Expect(storage.IsNotFound(e.store.Get(ctx, "/pods/ns/expiring", storage.GetOptions{},
		&example.Pod{}))).To(gomega.BeTrue())

	gomega.Expect(e.store.Create(ctx, "/pods/ns/kept", pod("ns", keptName), &example.Pod{}, 0)).To(gomega.Succeed())

	ttl := uint64(1)
	before = e.current(ctx)

	gomega.Expect(e.store.GuaranteedUpdate(ctx, "/pods/ns/kept", &example.Pod{}, false, nil,
		func(obj runtime.Object, _ storage.ResponseMeta) (runtime.Object, *uint64, error) {
			updated, ok := obj.(*example.Pod)
			if !ok {
				return nil, nil, fmt.Errorf("not a Pod: %T", obj)
			}

			updated.Labels = map[string]string{"updated": "true"}

			return updated, &ttl, nil
		}, nil)).To(gomega.MatchError(gomega.ContainSubstring("TTL")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))
}

// unsafeDeleteRefused checks that a delete with ExpectTransformOrDecodeError never deletes: the store has no unsafe
// delete of a corrupt object. A healthy object gets InvalidObj, also with a suggestion. An object that does not decode
// gets the error of its read, and a key with no object gets NotFound.
func unsafeDeleteRefused(ctx context.Context, e *env) {
	healthy := e.create(ctx, "ns", "healthy", nil)
	corruptKey := e.corrupt(ctx, "ns", "corrupt")
	before := e.current(ctx)
	unsafe := storage.DeleteOptions{ExpectTransformOrDecodeError: true}

	err := e.store.Delete(ctx, key(healthy), &example.Pod{}, nil, storage.ValidateAllObjectFunc, healthy, unsafe)
	gomega.Expect(storage.IsInvalidObj(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("the object is decodable from storage")))

	err = e.store.Delete(ctx, corruptKey, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil, unsafe)
	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(storage.IsInvalidObj(err) || storage.IsNotFound(err)).To(gomega.BeFalse(), "%v", err)

	err = e.store.Delete(ctx, resourcePrefix+"ns/missing", &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
		unsafe)
	gomega.Expect(storage.IsNotFound(err)).To(gomega.BeTrue(), "%v", err)

	stored := &example.Pod{}
	gomega.Expect(e.store.Get(ctx, key(healthy), storage.GetOptions{}, stored)).To(gomega.Succeed())
	gomega.Expect(stored.ResourceVersion).To(gomega.Equal(healthy.ResourceVersion))

	entry, _, err := e.driver.Get(ctx, corruptKey)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).NotTo(gomega.BeNil())
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))
}

// corruptList checks that a list ends with an error at an object that does not decode. A short list would hide the
// object from the client. A page before the object still works.
func corruptList(ctx context.Context, e *env) {
	e.create(ctx, "ns", "a", nil)
	e.corrupt(ctx, "ns", "b")
	e.create(ctx, "ns", "c", nil)

	gomega.Expect(e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true,
		Predicate: storage.Everything}, &example.PodList{})).NotTo(gomega.Succeed())

	first := &example.PodList{}
	gomega.Expect(e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true, Predicate: limit(1)},
		first)).To(gomega.Succeed())
	gomega.Expect(podNames(first)).To(gomega.Equal([]string{"a"}))

	gomega.Expect(e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true,
		Predicate: limit(1, first.Continue)}, &example.PodList{})).NotTo(gomega.Succeed())
}

// The names and the keys that the traps use more than once.
const (
	keptName   = "kept"
	nestedName = "a/b"
	keyA       = "/pods/ns/a"
)

// pod returns a Pod with the namespace and the name.
func pod(namespace, name string) *example.Pod {
	return &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

// key returns the key of a Pod.
func key(p *example.Pod) string {
	return resourcePrefix + p.Namespace + "/" + p.Name
}

// raw writes a Pod with the name at a key through the driver, as the store writes it.
func (e *env) raw(ctx context.Context, rawKey, name string) {
	ginkgo.GinkgoHelper()

	data, err := runtime.Encode(codec, pod("raw", name))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	_, err = e.driver.Write(ctx, rawKey, data, 0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

// corrupt writes bytes that do not decode at the key of a Pod through the driver, and returns the key.
func (e *env) corrupt(ctx context.Context, namespace, name string) string {
	ginkgo.GinkgoHelper()

	corruptKey := key(pod(namespace, name))
	_, err := e.driver.Write(ctx, corruptKey, []byte("corrupt"), 0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return corruptKey
}

// current returns the current revision of the driver.
func (e *env) current(ctx context.Context) int64 {
	ginkgo.GinkgoHelper()

	revision, err := e.driver.Revision(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return revision
}

// create creates a Pod with the labels, and returns the stored Pod.
func (e *env) create(ctx context.Context, namespace, name string, podLabels map[string]string) *example.Pod {
	ginkgo.GinkgoHelper()

	in, out := pod(namespace, name), &example.Pod{}
	in.Labels = podLabels
	gomega.Expect(e.store.Create(ctx, key(in), in, out, 0)).To(gomega.Succeed())

	return out
}

// list lists the Pods with the options.
func (e *env) list(ctx context.Context, opts storage.ListOptions) *example.PodList {
	ginkgo.GinkgoHelper()

	result := &example.PodList{}
	gomega.Expect(e.store.GetList(ctx, resourcePrefix, opts, result)).To(gomega.Succeed())

	return result
}

// podNames returns the names of the Pods of a list, in order.
func podNames(list *example.PodList) []string {
	names := []string{}
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

// limit returns a predicate that selects each Pod, with a limit and a continue token.
func limit(n int64, continueToken ...string) storage.SelectionPredicate {
	pred := storage.Everything
	pred.Limit = n

	if len(continueToken) > 0 {
		pred.Continue = continueToken[0]
	}

	return pred
}
