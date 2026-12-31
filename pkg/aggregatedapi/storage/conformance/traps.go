package conformance

import (
	"context"
	"fmt"
	"net/http"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// describeTraps adds the specs of the traps of a storage on a database.
func describeTraps(options Options) {
	ginkgo.Describe("in the traps of a storage on a database", func() {
		var env *testEnv

		ginkgo.BeforeEach(func() {
			env = newEnv(ginkgo.GinkgoT(), options)
		})

		traps := []struct {
			name string
			run  func(ctx context.Context, env *testEnv)
		}{
			{
				name: "keeps one list when writes come between its internal pages: a selector and a limit over many " +
					"objects",
				run: writesDuringList,
			},
			{
				name: "refuses an unsafe delete: a healthy object gets InvalidObj, a corrupt object " +
					"MethodNotAllowed with the place of its document, and the objects and the revision stay",
				run: unsafeDeleteRefused,
			},
			{
				name: "ends a list at an object that does not decode with a corrupt-object error, never with a short " +
					"list",
				run: corruptList,
			},
			{
				name: "ends a watch at an object that does not decode with exactly one ERROR event, then closes it",
				run:  corruptWatch,
			},
			{
				name: "answers a get, an update and a delete of an object that does not decode with a corrupt-object " +
					"error, and writes nothing",
				run: corruptWrites,
			},
		}

		for _, trap := range traps {
			ginkgo.It(trap.name, func(ctx ginkgo.SpecContext) { trap.run(ctx, env) })
		}
	})
}

// writesDuringList checks a list whose selector drops most objects, with a write after each internal page.
func writesDuringList(ctx context.Context, env *testEnv) {
	var want []string

	selected := labels.Set{"selected": labelTrue}

	for i := range 60 {
		name := fmt.Sprintf("pod-%02d", i)

		var podLabels labels.Set
		if i%6 == 0 {
			podLabels = selected

			want = append(want, name)
		}

		env.create(ctx, "ns", name, podLabels)
	}

	var writes atomic.Int32

	restore := env.driver.setHook(func(ctx context.Context, _ []mvcc.Entry) error {
		env.create(ctx, "ns", fmt.Sprintf("pod-%02d-later", writes.Add(1)), selected)

		return nil
	})
	defer restore()

	pred := limit(2)
	pred.Label = labels.SelectorFromSet(selected)
	pred.GetAttrs = func(obj runtime.Object) (labels.Set, fields.Set, error) {
		pod, ok := obj.(*example.Pod)
		if !ok {
			return nil, nil, fmt.Errorf("not a Pod: %T", obj)
		}

		return pod.Labels, nil, nil
	}

	var (
		names    []string
		revision string
	)

	for {
		page := &example.PodList{}
		options := storage.ListOptions{Recursive: true, Predicate: pred}
		gomega.Expect(env.store.GetList(ctx, resourcePrefix+"ns", options, page)).To(gomega.Succeed())

		if revision == "" {
			revision = page.ResourceVersion
		}

		gomega.Expect(page.ResourceVersion).To(gomega.Equal(revision))
		names = append(names, podNames(page)...)

		pred.Continue = page.Continue
		if pred.Continue == "" {
			break
		}
	}

	gomega.Expect(names).To(gomega.Equal(want))
	gomega.Expect(writes.Load()).To(gomega.BeNumerically(">", 5), "the list reads several internal pages")
}

// unsafeDeleteRefused checks that an unsafe delete never deletes, and that the API sends the 405 of a corrupt object.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/corrupt_obj_deleter.go: corruptObjectDeleter
func unsafeDeleteRefused(ctx context.Context, env *testEnv) {
	healthy := env.create(ctx, "ns", "healthy", nil)
	corruptKey := env.corrupt(ctx, "ns", "corrupt")
	before := env.current(ctx)
	unsafe := storage.DeleteOptions{ExpectTransformOrDecodeError: true}

	err := env.store.Delete(ctx, key(healthy), &example.Pod{}, nil, storage.ValidateAllObjectFunc, healthy, unsafe)
	gomega.Expect(storage.IsInvalidObj(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("the object is decodable from storage")))

	validated := false
	dryRun := func(context.Context, runtime.Object) error {
		validated = true

		return errDryRun
	}

	err = env.store.Delete(ctx, corruptKey, &example.Pod{}, nil, dryRun, nil, unsafe)

	gomega.Expect(validated).To(gomega.BeFalse(), "the store calls no validation")
	gomega.Expect(apierrors.IsMethodNotSupported(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.And(
		gomega.ContainSubstring("has no unsafe delete"),
		gomega.ContainSubstring("the document of the key"),
		gomega.ContainSubstring(corruptKey),
		gomega.ContainSubstring(env.driver.Locate(corruptKey)),
	)))

	sent := storeerr.InterpretDeleteError(err, schema.GroupResource{Resource: "pods"}, "corrupt")
	gomega.Expect(sent).To(gomega.BeIdenticalTo(err), "the registry sends the answer as it is")

	sentCode := responsewriters.ErrorToAPIStatus(sent).Code
	gomega.Expect(sentCode).To(
		gomega.BeEquivalentTo(http.StatusMethodNotAllowed),
		"the API sends the answer as it is: %v",
		sent,
	)

	missingKey := resourcePrefix + "ns/missing"
	err = env.store.Delete(ctx, missingKey, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil, unsafe)
	gomega.Expect(storage.IsNotFound(err)).To(gomega.BeTrue(), "%v", err)

	stored := &example.Pod{}
	gomega.Expect(env.store.Get(ctx, key(healthy), storage.GetOptions{}, stored)).To(gomega.Succeed())
	gomega.Expect(stored.ResourceVersion).To(gomega.Equal(healthy.ResourceVersion))

	entry, _, err := env.driver.Get(ctx, corruptKey)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).NotTo(gomega.BeNil())
	gomega.Expect(env.current(ctx)).To(gomega.Equal(before))
}

// corruptList checks the corrupt-object error of a list at a value that does not decode, and a page before it.
func corruptList(ctx context.Context, env *testEnv) {
	env.create(ctx, "ns", "a", nil)
	corruptKey := env.corrupt(ctx, "ns", "b")
	env.create(ctx, "ns", "c", nil)

	everything := storage.ListOptions{Recursive: true, Predicate: storage.Everything}
	corruptError(corruptKey, env.store.GetList(ctx, resourcePrefix+"ns", everything, &example.PodList{}))

	first := &example.PodList{}
	firstPage := storage.ListOptions{Recursive: true, Predicate: limit(1)}
	gomega.Expect(env.store.GetList(ctx, resourcePrefix+"ns", firstPage, first)).To(gomega.Succeed())
	gomega.Expect(podNames(first)).To(gomega.Equal([]string{"a"}))

	secondPage := storage.ListOptions{Recursive: true, Predicate: limit(1, first.Continue)}
	corruptError(corruptKey, env.store.GetList(ctx, resourcePrefix+"ns", secondPage, &example.PodList{}))
}

// corruptError checks that err is the corrupt-object error of key, with the error of the codec in it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/corrupt_obj_deleter.go: corruptObjectDeleter.Get
func corruptError(key string, err error) {
	ginkgo.GinkgoHelper()

	gomega.Expect(err).To(gomega.HaveOccurred())
	gomega.Expect(storage.IsCorruptObject(err)).To(gomega.BeTrue(), "%v", err)
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(key)))
	gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("json")))
}

// corruptWatch checks that a watch ends at a value that does not decode, with exactly one ERROR event of InternalError.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/watcher_tests.go: RunWatchErrorIsBlockingFurtherEvents
func corruptWatch(ctx context.Context, env *testEnv) {
	start := env.create(ctx, "ns", "a", nil)

	podWatch, err := env.store.Watch(ctx, resourcePrefix, storage.ListOptions{
		ResourceVersion: start.ResourceVersion,
		Recursive:       true,
		Predicate:       storage.Everything,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(podWatch.Stop)

	env.corrupt(ctx, "ns", "b")
	env.create(ctx, "ns", "c", nil)

	events := untilClosed(podWatch)
	gomega.Expect(events).To(gomega.HaveLen(1), "the watch sends exactly one event: %v", events)
	gomega.Expect(events[0].Type).To(gomega.Equal(watch.Error), "%#v", events[0])

	status, ok := events[0].Object.(*metav1.Status)
	gomega.Expect(ok).To(gomega.BeTrue(), "%#v", events[0].Object)
	gomega.Expect(status.Reason).To(gomega.Equal(metav1.StatusReasonInternalError), "%#v", status)
}

// untilClosed reads the events of a watch until it closes, and fails at an event after an ERROR or at watchTimeout.
func untilClosed(podWatch watch.Interface) []watch.Event {
	ginkgo.GinkgoHelper()

	var events []watch.Event

	deadline := time.After(watchTimeout)

	for {
		select {
		case event, open := <-podWatch.ResultChan():
			if !open {
				return events
			}

			events = append(events, event)
			gomega.Expect(events[0].Type).To(gomega.Equal(watch.Error), "the first event: %v", events)
			gomega.Expect(events).To(gomega.HaveLen(1), "an event after the ERROR event: %v", events)
		case <-deadline:
			ginkgo.Fail(fmt.Sprintf("the watch is open after %v, with the events %v", watchTimeout, events))
		}
	}
}

// corruptWrites checks the corrupt-object error of a get, an update and a delete of a value that does not decode.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/testing/store_tests.go: RunTestTransformationFailure
func corruptWrites(ctx context.Context, env *testEnv) {
	corruptKey := env.corrupt(ctx, "ns", "b")
	before := env.current(ctx)

	corruptError(corruptKey, env.store.Get(ctx, corruptKey, storage.GetOptions{}, &example.Pod{}))

	called := false
	update := storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
		called = true

		return obj, nil
	})

	corruptError(corruptKey, env.store.GuaranteedUpdate(ctx, corruptKey, &example.Pod{}, false, nil, update, nil))
	gomega.Expect(called).To(gomega.BeFalse(), "the update gets no object")

	deleteErr := env.store.Delete(
		ctx,
		corruptKey,
		&example.Pod{},
		nil,
		storage.ValidateAllObjectFunc,
		nil,
		storage.DeleteOptions{},
	)
	corruptError(corruptKey, deleteErr)

	entry, _, err := env.driver.Get(ctx, corruptKey)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(entry).NotTo(gomega.BeNil())
	gomega.Expect(entry.Value).To(gomega.Equal([]byte("corrupt")))
	gomega.Expect(env.current(ctx)).To(gomega.Equal(before))
}

// errDryRun is the error of the validation of a dry run of an unsafe delete, as the registry gives it.
var errDryRun = fmt.Errorf("aborting unsafe delete, dry run requested: %w", sharederrors.ErrRefused)

// pod returns a Pod with the namespace and the name.
func pod(namespace, name string) *example.Pod {
	return &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
}

// key returns the key of a Pod.
func key(pod *example.Pod) string {
	return resourcePrefix + pod.Namespace + "/" + pod.Name
}

// corrupt writes bytes that do not decode at the key of a Pod through the driver, and returns the key.
func (env *testEnv) corrupt(ctx context.Context, namespace, name string) string {
	ginkgo.GinkgoHelper()

	corruptKey := key(pod(namespace, name))
	_, err := env.driver.Write(ctx, corruptKey, []byte("corrupt"), 0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return corruptKey
}

// current returns the current revision of the driver.
func (env *testEnv) current(ctx context.Context) int64 {
	ginkgo.GinkgoHelper()

	revision, err := env.driver.Revision(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return revision
}

// create creates a Pod with the labels, and returns the stored Pod.
func (env *testEnv) create(ctx context.Context, namespace, name string, podLabels map[string]string) *example.Pod {
	ginkgo.GinkgoHelper()

	in := pod(namespace, name)
	in.Labels = podLabels
	out := &example.Pod{}
	gomega.Expect(env.store.Create(ctx, key(in), in, out, 0)).To(gomega.Succeed())

	return out
}

// podNames returns the names of the Pods of a list, in order.
func podNames(list *example.PodList) []string {
	names := []string{}
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

// limit returns a predicate that selects each Pod, with a limit of size and a continue token.
func limit(size int64, continueToken ...string) storage.SelectionPredicate {
	pred := storage.Everything
	pred.Limit = size

	if len(continueToken) > 0 {
		pred.Continue = continueToken[0]
	}

	return pred
}
