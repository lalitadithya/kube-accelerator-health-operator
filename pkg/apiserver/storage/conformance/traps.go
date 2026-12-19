package conformance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	"k8s.io/apiserver/pkg/storage"
	storeerr "k8s.io/apiserver/pkg/storage/errors"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// describeTraps adds the specs of the traps of a storage on a database, from the bugs of kine, k8s-dqlite and the
// stores of NVSentinel. They check the pages of a list after writes, the ends of a key range, and an aborted write.
// They check the refusal of a TTL and of an unsafe delete. They check each read and write of an object that does not
// decode: a list, a watch, a get, an update and a delete. They also check that a watch of the store sends no bookmark.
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
			{name: "refuses an unsafe delete: a healthy object gets InvalidObj, a corrupt object " +
				"MethodNotAllowed with the fix, and the objects and the revision stay", run: unsafeDeleteRefused},
			{name: "ends a list at an object that does not decode with a corrupt-object error, never with a short " +
				"list", run: corruptList},
			{name: "ends a watch at an object that does not decode with exactly one ERROR event, then closes it",
				run: corruptWatch},
			{name: "answers a get, an update and a delete of an object that does not decode with a corrupt-object " +
				"error, and writes nothing", run: corruptWrites},
			{name: "sends no bookmark in a watch that allows bookmarks: the watch cache makes the bookmarks",
				run: noBookmarks},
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

	selected := labels.Set{"selected": labelTrue}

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
		_, err := e.driver.Write(ctx, outside, []byte("outside"), 0, mvcc.Previous{})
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

// abortedWrite checks that a write that fails its compare or has no value writes nothing, and takes no revision. It
// also checks an update and a delete, with and without the previous entry of the store. A create revision of another
// entry fails the compare, as a mod revision of another entry does.
func abortedWrite(ctx context.Context, e *env) {
	before := e.current(ctx)

	// A nil value with the expected revision 0 is a create with no value, not a delete of a key that does not exist.
	_, err := e.driver.Write(ctx, keyA, nil, 0, mvcc.Previous{})
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("a create needs a value")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))

	created, err := e.driver.Write(ctx, keyA, []byte("1"), 0, mvcc.Previous{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(created).To(gomega.Equal(before + 1))

	_, err = e.driver.Write(ctx, keyA, []byte("2"), 0, mvcc.Previous{})
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	entry, _, err := e.driver.Get(ctx, keyA)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).To(gomega.Equal(&mvcc.Entry{Key: keyA, Value: []byte("1"), ModRevision: created,
		CreateRevision: created}))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(created))

	_, err = e.driver.Write(ctx, keyA, []byte("2"), created+1, mvcc.Previous{})
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	_, err = e.driver.Write(ctx, "/pods/ns/missing", nil, created, mvcc.Previous{})
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	_, err = e.driver.Write(ctx, "/pods/ns/missing", nil, created, mvcc.Previous{CreateRevision: created,
		Value: []byte("1")})
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))

	// With no previous entry, the driver finds the create revision itself.
	updated, err := e.driver.Write(ctx, keyA, []byte("2"), created, mvcc.Previous{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	_, err = e.driver.Write(ctx, keyA, []byte("3"), updated, mvcc.Previous{CreateRevision: created + 1,
		Value: []byte("2")})
	gomega.Expect(err).To(gomega.MatchError(mvcc.ErrConflict))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(updated))

	changed, err := e.driver.Write(ctx, keyA, []byte("3"), updated, mvcc.Previous{CreateRevision: created,
		Value: []byte("2")})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	entry, _, err = e.driver.Get(ctx, keyA)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).To(gomega.Equal(&mvcc.Entry{Key: keyA, Value: []byte("3"), ModRevision: changed,
		CreateRevision: created}))

	deleted, err := e.driver.Write(ctx, keyA, nil, changed, mvcc.Previous{CreateRevision: created,
		Value: []byte("3")})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect([]int64{updated, changed, deleted}).To(gomega.Equal([]int64{created + 1, created + 2, created + 3}))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(deleted))

	entry, _, err = e.driver.Get(ctx, keyA)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).To(gomega.BeNil())

	// A delete with no previous entry reads the entry for its tombstone.
	again, err := e.driver.Write(ctx, keyA, []byte("4"), 0, mvcc.Previous{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	removed, err := e.driver.Write(ctx, keyA, nil, again, mvcc.Previous{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(removed).To(gomega.Equal(again + 1))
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

			updated.Labels = map[string]string{"updated": labelTrue}

			return updated, &ttl, nil
		}, nil)).To(gomega.MatchError(gomega.ContainSubstring("TTL")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))
}

// unsafeDeleteRefused checks that a delete with ExpectTransformOrDecodeError never deletes: the store has no unsafe
// delete of a corrupt object. A healthy object gets InvalidObj, also with a suggestion, and a key with no object gets
// NotFound. An object that does not decode gets MethodNotAllowed (405), and no call of the validation: the registry
// calls the validation to stop a dry run. The message has the fix, and names the document (see Driver.Locate).
//
// The registry and the API send the 405 as it is. ErrorToAPIStatus of the handlers reads only the type of the error,
// so a wrapped 405 would get to the client as a 500.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/corrupt_obj_deleter.go: corruptObjectDeleter
func unsafeDeleteRefused(ctx context.Context, e *env) {
	healthy := e.create(ctx, "ns", "healthy", nil)
	corruptKey := e.corrupt(ctx, "ns", "corrupt")
	before := e.current(ctx)
	unsafe := storage.DeleteOptions{ExpectTransformOrDecodeError: true}

	err := e.store.Delete(ctx, key(healthy), &example.Pod{}, nil, storage.ValidateAllObjectFunc, healthy, unsafe)
	gomega.Expect(storage.IsInvalidObj(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("the object is decodable from storage")))

	validated := false
	err = e.store.Delete(ctx, corruptKey, &example.Pod{}, nil, func(context.Context, runtime.Object) error {
		validated = true

		return errDryRun
	}, nil, unsafe)

	gomega.Expect(validated).To(gomega.BeFalse(), "the store calls no validation")
	gomega.Expect(apierrors.IsMethodNotSupported(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.And(gomega.ContainSubstring("has no unsafe delete"),
		gomega.ContainSubstring("repair or remove the document of the key"), gomega.ContainSubstring(corruptKey),
		gomega.ContainSubstring(e.driver.Locate(corruptKey)))))

	sent := storeerr.InterpretDeleteError(err, schema.GroupResource{Resource: "pods"}, "corrupt")
	gomega.Expect(sent).To(gomega.BeIdenticalTo(err), "the registry sends the answer as it is")
	gomega.Expect(responsewriters.ErrorToAPIStatus(sent).Code).To(gomega.BeEquivalentTo(http.StatusMethodNotAllowed),
		"the API sends the answer as it is: %v", sent)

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

// corruptList checks that a list ends with a corrupt-object error at an object that does not decode. A short list
// would hide the object from the client. A page before the object still works.
func corruptList(ctx context.Context, e *env) {
	e.create(ctx, "ns", "a", nil)
	corruptKey := e.corrupt(ctx, "ns", "b")
	e.create(ctx, "ns", "c", nil)

	corruptError(corruptKey, e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true,
		Predicate: storage.Everything}, &example.PodList{}))

	first := &example.PodList{}
	gomega.Expect(e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true, Predicate: limit(1)},
		first)).To(gomega.Succeed())
	gomega.Expect(podNames(first)).To(gomega.Equal([]string{"a"}))

	corruptError(corruptKey, e.store.GetList(ctx, resourcePrefix+"ns", storage.ListOptions{Recursive: true,
		Predicate: limit(1, first.Continue)}, &example.PodList{}))
}

// corruptError checks that err is the corrupt-object error of key, with the error of the codec in it. The API answers
// it with InternalError, as for etcd3.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/corrupt_obj_deleter.go: corruptObjectDeleter.Get
func corruptError(key string, err error) {
	ginkgo.GinkgoHelper()

	gomega.Expect(storage.IsCorruptObject(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(key)))
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("json")))
}

// corruptWatch checks that a watch ends at an event whose value does not decode: exactly one ERROR event, with the
// status InternalError, then the end of the watch. It reads each event until the channel closes. A watch that skips
// the event would leave the watch cache with the old object, and with no error. A watch that sends a later event, or
// a second ERROR event, fails too.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/watcher_tests.go: RunWatchErrorIsBlockingFurtherEvents
func corruptWatch(ctx context.Context, e *env) {
	start := e.create(ctx, "ns", "a", nil)

	w, err := e.store.Watch(ctx, resourcePrefix, storage.ListOptions{ResourceVersion: start.ResourceVersion,
		Recursive: true, Predicate: storage.Everything})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(w.Stop)

	e.corrupt(ctx, "ns", "b")
	e.create(ctx, "ns", "c", nil)

	events := untilClosed(w, watchTimeout)
	gomega.Expect(events).To(gomega.HaveLen(1), "the watch sends exactly one event: %v", eventTypes(events))
	gomega.Expect(events[0].Type).To(gomega.Equal(watch.Error), "%#v", events[0])

	status, ok := events[0].Object.(*metav1.Status)
	gomega.Expect(ok).To(gomega.BeTrue(), "%#v", events[0].Object)
	gomega.Expect(status.Reason).To(gomega.Equal(metav1.StatusReasonInternalError), "%#v", status)
}

// untilClosed reads each event of w until its channel closes. It fails at the first event after an ERROR event, and
// when the channel stays open for timeout.
func untilClosed(w watch.Interface, timeout time.Duration) []watch.Event {
	ginkgo.GinkgoHelper()

	var events []watch.Event

	deadline := time.After(timeout)

	for {
		select {
		case event, open := <-w.ResultChan():
			if !open {
				return events
			}

			events = append(events, event)
			gomega.Expect(events[0].Type).To(gomega.Equal(watch.Error), "the first event: %v", eventTypes(events))
			gomega.Expect(events).To(gomega.HaveLen(1), "an event after the ERROR event: %v", eventTypes(events))
		case <-deadline:
			ginkgo.Fail(fmt.Sprintf("the watch is open after %v, with the events %v", timeout, eventTypes(events)))
		}
	}
}

// eventTypes returns the types of events, for a message.
func eventTypes(events []watch.Event) []watch.EventType {
	types := make([]watch.EventType, 0, len(events))
	for _, event := range events {
		types = append(types, event.Type)
	}

	return types
}

// corruptWrites checks a get, an update and a delete of an object that does not decode. Each one gives the
// corrupt-object error of the key, which the API answers with InternalError. The object and the revision stay.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestTransformationFailure
func corruptWrites(ctx context.Context, e *env) {
	corruptKey := e.corrupt(ctx, "ns", "b")
	before := e.current(ctx)

	corruptError(corruptKey, e.store.Get(ctx, corruptKey, storage.GetOptions{}, &example.Pod{}))

	called := false

	corruptError(corruptKey, e.store.GuaranteedUpdate(ctx, corruptKey, &example.Pod{}, false, nil,
		storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
			called = true

			return obj, nil
		}), nil))
	gomega.Expect(called).To(gomega.BeFalse(), "the update gets no object")

	corruptError(corruptKey, e.store.Delete(ctx, corruptKey, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil,
		storage.DeleteOptions{}))

	entry, _, err := e.driver.Get(ctx, corruptKey)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).NotTo(gomega.BeNil())
	gomega.Expect(entry.Value).To(gomega.Equal([]byte("corrupt")))
	gomega.Expect(e.current(ctx)).To(gomega.Equal(before))
}

// noBookmarks checks that a watch of the store that allows bookmarks gets no BOOKMARK event, also after a write
// outside its key. The conformance test RunTestWatchDispatchBookmarkEvents with false, as etcd3 runs it, cannot fail
// on a bookmark.
func noBookmarks(ctx context.Context, e *env) {
	watched := e.create(ctx, "ns", "watched", nil)

	predicate := storage.Everything
	predicate.AllowWatchBookmarks = true

	w, err := e.store.Watch(ctx, key(watched), storage.ListOptions{ResourceVersion: watched.ResourceVersion,
		Predicate: predicate})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(w.Stop)

	e.create(ctx, "other", "watched", nil)

	gomega.Consistently(w.ResultChan()).WithTimeout(bookmarkWait).ShouldNot(gomega.Receive())
}

// errDryRun is the error of the validation of a dry run of an unsafe delete, as the registry gives it.
var errDryRun = errors.New("aborting unsafe delete, dry run requested")

// The times of the traps of a watch: the longest wait for an event, and the time for which no bookmark may come.
const (
	watchTimeout = 10 * time.Second
	bookmarkWait = 3 * time.Second
)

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

	_, err = e.driver.Write(ctx, rawKey, data, 0, mvcc.Previous{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

// corrupt writes bytes that do not decode at the key of a Pod through the driver, and returns the key.
func (e *env) corrupt(ctx context.Context, namespace, name string) string {
	ginkgo.GinkgoHelper()

	corruptKey := key(pod(namespace, name))
	_, err := e.driver.Write(ctx, corruptKey, []byte("corrupt"), 0, mvcc.Previous{})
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
