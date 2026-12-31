package robustness

import (
	"context"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"
	"k8s.io/apiserver/pkg/storage/cacher/consistency"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

const (
	// keyCount is the number of the keys of a run. Few keys give many conflicts.
	keyCount = 16

	// writers is the number of the writers of each apiserver.
	writers = 4

	// readers is the number of the readers of each apiserver.
	readers = 2

	// pageSize is the limit of each page of a paged list.
	pageSize = 5

	// recentRevisions is the range of the revisions of an exact list: one of the last revisions of the run.
	recentRevisions = 64

	// clientTimeout is the timeout of the clients of the database, as the default of the timeout flags of the apiserver.
	clientTimeout = 10 * time.Second

	// faultGap is the time of the traffic before each failure.
	faultGap = 3 * time.Second

	// healthTimeout is the longest wait for a healthy database after a failure.
	healthTimeout = 2 * time.Minute

	// catchUpTimeout is the longest wait for the watches at the end of a run.
	catchUpTimeout = 2 * time.Minute

	// retryDelay is the wait before a watch starts again, and before a list again.
	retryDelay = 100 * time.Millisecond

	// emptySessions is the number of the started sessions with no event after which a watch of the store lists again.
	emptySessions = 5

	// killAttempts is the largest number of the attempts of a failure that ends the watches of the stores.
	killAttempts = 50

	// resumeWait is the longest wait after one kill for the end of a session of the watch of each store.
	resumeWait = time.Second

	// causeLength is the length of the start of an error that the summary groups by.
	causeLength = 90

	// cacheCheckPeriod is the time between two consistency checks of each watch cache.
	cacheCheckPeriod = time.Second

	// recheckAttempts is the most runs of a consistency check that gets 410: the cache then moves to a later revision.
	recheckAttempts = 10

	// recheckDelay is the wait before a consistency check runs again after a 410.
	recheckDelay = 10 * time.Millisecond

	// roundsEnv sets the number of the rounds of the failures of a run. The default is one round.
	roundsEnv = "ROBUSTNESS_ROUNDS"

	// timeoutEnv sets the timeout of the clients of the apiservers, such as 2s. The default is clientTimeout.
	timeoutEnv = "ROBUSTNESS_CLIENT_TIMEOUT"

	// tokenLabel is the label of the token of a value.
	tokenLabel = "token"

	// prevLabel is the label of the token of the version that an update replaced.
	prevLabel = "prev"

	// prefix is the prefix of the keys of the Pods.
	prefix = "/pods/"

	// namespace is the namespace of the Pods.
	namespace = "ns"

	// referenceWatch is the name of the watch of the driver that gives the commits.
	referenceWatch = "reference"
)

// backend is the database of a run: it opens the drivers of the apiservers, and has the failures of a round.
type backend interface {
	// open returns a new driver of the Pods on a new client of the database, which the spec closes at its end.
	open(ctx context.Context) mvcc.Driver

	// faults returns the failures of one round, in their order.
	faults() []fault

	// waitHealthy waits until the database serves the clients again after a failure.
	waitHealthy(ctx context.Context) error

	// unsent reports whether the error of a write proves that the write never got to the database.
	unsent(err error) bool
}

// checkRun executes the run, and checks its history with the witness and with extraChecks.
func checkRun(ctx context.Context, testRun *run) {
	GinkgoHelper()

	runHistory := testRun.execute(ctx, rounds())

	var errs []error

	errs = append(errs, testRun.failures...)
	errs = append(errs, testRun.uncheckedCaches()...)
	errs = append(errs, runHistory.check()...)

	for _, check := range extraChecks {
		if err := check(runHistory); err != nil {
			errs = append(errs, err)
		}
	}

	AddReportEntry("robustness run", testRun.summary(runHistory))
	GinkgoWriter.Println(testRun.summary(runHistory))

	Expect(errs).To(BeEmpty())
}

// digits are the numbers in an error, such as a key or a revision. The summary groups the errors with no numbers.
var digits = regexp.MustCompile(`[0-9]+`)

// timeout returns the timeout of the clients of the apiservers, from timeoutEnv.
func timeout() time.Duration {
	parsed, err := time.ParseDuration(os.Getenv(timeoutEnv))
	if err == nil && parsed > 0 {
		return parsed
	}

	return clientTimeout
}

// groupOptions returns the options of the committers of the apiservers: the default caps, and the client timeout.
func groupOptions() groupcommit.Options {
	return groupcommit.Options{
		MaxWrites: groupcommit.DefaultMaxWrites,
		MaxBytes:  groupcommit.DefaultMaxBytes,
		Timeout:   timeout(),
	}
}

// rounds returns the number of the rounds of the failures of a run, from roundsEnv.
func rounds() int {
	parsed, err := strconv.Atoi(os.Getenv(roundsEnv))
	if err == nil && parsed > 0 {
		return parsed
	}

	return 1
}

// server is one replica of the apiserver in a run: its own client of the database, a driver, a store and a watch cache.
type server struct {
	// name is the name of the apiserver, such as a.
	name string

	// store is the store of the apiserver.
	store *mvcc.Store

	// cache is the watch cache of the apiserver.
	cache *cacherstorage.Cacher

	// cacher is the delegator of the watch cache, as the registry of the apiserver uses it.
	cacher *cacherstorage.CacheDelegator
}

// run is one robustness run on a new database: its apiservers, the reference watch, and the record of the history.
type run struct {
	// backend is the database of the run.
	backend backend

	// servers are the apiservers of the run.
	servers []*server

	// keys are the keys of the Pods of the run.
	keys []string

	// reference is the driver of the reference watch, on its own client.
	reference mvcc.Driver

	// start is the revision before the clients start.
	start int64

	// initial is the state at start.
	initial map[string]itemState

	// clock is the start of the times of the operations.
	clock time.Time

	// written is the largest revision of a write that is done: the exact lists read before it.
	written atomic.Int64

	// tokens counts the tokens of the writes.
	tokens atomic.Int64

	// last is the last revision of each watch.
	last map[string]*atomic.Int64

	// traffic waits for the clients.
	traffic sync.WaitGroup

	// watchers waits for the watches.
	watchers sync.WaitGroup

	// mu guards the record: the operations, the sessions of the watches, the failures and the injected faults.
	mu sync.Mutex

	// ops are the operations of the clients.
	ops []op

	// watches are the sessions of each watch, by the name of the watch.
	watches map[string][]session

	// failures are the failures that the run found itself.
	failures []error

	// faults describe the injected failures, for the summary.
	faults []string

	// checks counts the consistency checks of the cache of each apiserver during the traffic, by their result.
	checks map[string]map[string]int
}

// newRun returns a run with servers apiservers on the database of runBackend.
func newRun(ctx context.Context, runBackend backend, servers int) *run {
	GinkgoHelper()

	testRun := &run{
		backend: runBackend,
		last:    map[string]*atomic.Int64{},
		watches: map[string][]session{},
		checks:  map[string]map[string]int{},
	}

	for i := range keyCount {
		testRun.keys = append(testRun.keys, fmt.Sprintf("%s%s/k%02d", prefix, namespace, i))
	}

	for i := range servers {
		testRun.servers = append(testRun.servers, testRun.newServer(ctx, string(rune('a'+i))))
	}

	testRun.reference = runBackend.open(ctx)

	return testRun
}

// newServer returns an apiserver with its own client, driver and store. Its watch cache starts later.
func (r *run) newServer(ctx context.Context, name string) *server {
	GinkgoHelper()

	store, err := mvcc.New(r.backend.open(ctx), mvcc.Config{
		Codec:          codec,
		ResourcePrefix: prefix,
		GroupResource:  schema.GroupResource{Resource: "pods"},
	})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(store.Close)

	return &server{name: name, store: store}
}

// startCache starts the watch cache of the server as the apiserver does, and waits until it is ready.
func (s *server) startCache(ctx context.Context) {
	GinkgoHelper()

	cacher, err := cacherstorage.NewCacherFromConfig(cacherstorage.Config{
		Storage:             s.store,
		Versioner:           storage.APIObjectVersioner{},
		GroupResource:       schema.GroupResource{Resource: "pods"},
		EventsHistoryWindow: cacherstorage.DefaultEventFreshDuration,
		ResourcePrefix:      prefix,
		KeyFunc: func(obj runtime.Object) (string, error) {
			return storage.NamespaceKeyFunc(prefix, obj)
		},
		GetAttrsFunc: storage.DefaultNamespaceScopedAttr,
		NewFunc:      func() runtime.Object { return &example.Pod{} },
		NewListFunc:  func() runtime.Object { return &example.PodList{} },
		Codec:        codec,
	})
	Expect(err).NotTo(HaveOccurred())

	s.cache = cacher
	s.cacher = cacherstorage.NewCacheDelegator(cacher, s.store)

	DeferCleanup(func() {
		s.cacher.Stop()
		cacher.Stop()
	})

	waitCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	Expect(cacher.Wait(waitCtx)).To(Succeed())
}

// execute runs the clients and the watches through rounds of failures, and returns the history of the run.
func (r *run) execute(ctx context.Context, rounds int) *history {
	GinkgoHelper()

	r.seed(ctx)

	for _, s := range r.servers {
		s.startCache(ctx)
	}

	r.clock = time.Now()

	watchCtx, stopWatches := context.WithCancel(ctx)
	defer stopWatches()

	r.startWatches(watchCtx)

	trafficCtx, stopTraffic := context.WithCancel(ctx)
	defer stopTraffic()

	r.startTraffic(trafficCtx)
	r.traffic.Go(func() { r.checkCachesWhile(trafficCtx) })
	r.injectFaults(ctx, rounds)

	stopTraffic()
	r.traffic.Wait()

	final := r.catchUp(ctx)
	r.checkCaches(ctx)

	stopWatches()
	r.watchers.Wait()

	return r.history(final)
}

// checkCaches compares the watch cache of each apiserver with its store, with the consistency checker of the cache.
func (r *run) checkCaches(ctx context.Context) {
	for _, s := range r.servers {
		checker := consistency.NewChecker(
			prefix,
			schema.GroupResource{Resource: "pods"},
			func() runtime.Object { return &example.PodList{} },
			s.cache,
			s.store,
		)

		digests, err := checker.CalculateDigests(ctx)

		switch {
		case err != nil:
			r.fail(fmt.Errorf("the consistency check of the cache of %s failed: %w", s.name, err))
		case digests.CacheDigest != digests.EtcdDigest || digests.DiffDetail != nil:
			r.fail(fmt.Errorf(
				"the cache of %s differs from its store at the revision %s: %+v",
				s.name,
				digests.ResourceVersion,
				digests,
			))
		}
	}
}

// The results of a consistency check during the traffic, in the summary.
const (
	// checkCompared is a check that compared the cache with the store.
	checkCompared = "compared"

	// checkComparedAgain is a check that compared after a 410: its first revision was inside a group.
	checkComparedAgain = "compared after a 410"

	// checkSkipped is a check that did not compare, such as while the database fails.
	checkSkipped = "skipped"
)

// checkCachesWhile compares the watch cache of each apiserver with its store each cacheCheckPeriod until ctx ends.
func (r *run) checkCachesWhile(ctx context.Context) {
	ticker := time.NewTicker(cacheCheckPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		for _, s := range r.servers {
			r.checkCache(ctx, s)
		}
	}
}

// checkCache runs the consistency check of the cache of the apiserver, again after a 410, and counts its result.
func (r *run) checkCache(ctx context.Context, apiserver *server) {
	checker := consistency.NewChecker(
		prefix,
		schema.GroupResource{Resource: "pods"},
		func() runtime.Object { return &example.PodList{} },
		apiserver.cache,
		apiserver.store,
	)

	result := checkCompared

	for range recheckAttempts {
		digests, err := checker.CalculateDigests(ctx)
		if err != nil {
			if apierrors.IsResourceExpired(err) {
				result = checkComparedAgain

				sleep(ctx, recheckDelay)

				continue
			}

			r.countCheck(apiserver.name, checkSkipped)

			return
		}

		if digests.CacheDigest != digests.EtcdDigest || digests.DiffDetail != nil {
			r.fail(fmt.Errorf(
				"the cache of %s differs from its store at the revision %s: %+v",
				apiserver.name,
				digests.ResourceVersion,
				digests,
			))
		}

		r.countCheck(apiserver.name, result)

		return
	}

	r.countCheck(apiserver.name, checkSkipped)
}

// countCheck counts a result of a consistency check of the cache of the apiserver.
func (r *run) countCheck(apiserver, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.checks[apiserver] == nil {
		r.checks[apiserver] = map[string]int{}
	}

	r.checks[apiserver][result]++
}

// uncheckedCaches returns an error for each apiserver whose cache no consistency check compared during the traffic.
func (r *run) uncheckedCaches() []error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var errs []error

	for _, s := range r.servers {
		compared := r.checks[s.name][checkCompared] + r.checks[s.name][checkComparedAgain]
		if compared == 0 {
			errs = append(errs, fmt.Errorf("no consistency check compared the cache of %s during the traffic", s.name))
		}
	}

	return errs
}

// seed creates the first half of the keys, and reads them through each driver, so that each watch can start there.
func (r *run) seed(ctx context.Context) {
	GinkgoHelper()

	seeder := r.servers[0].store
	for _, key := range r.keys[:keyCount/2] {
		Expect(seeder.Create(ctx, key, newPod(key, "seed-"+path.Base(key)), &example.Pod{}, 0)).To(Succeed())
	}

	options := storage.ListOptions{Recursive: true, Predicate: storage.Everything}

	for i, s := range r.servers {
		list := &example.PodList{}
		Expect(s.store.GetList(ctx, prefix, options, list)).To(Succeed())

		if i == 0 {
			r.start = revisionOf(list.ResourceVersion)
			r.initial = itemsOf(list.Items)
		}

		Expect(revisionOf(list.ResourceVersion)).To(Equal(r.start))
	}

	response, err := r.reference.Range(ctx, mvcc.RangeRequest{Start: prefix, End: prefixEnd(prefix)})
	Expect(err).NotTo(HaveOccurred())
	Expect(response.Revision).To(Equal(r.start))
}

// now returns the time since the start of the run.
func (r *run) now() time.Duration {
	return time.Since(r.clock)
}

// record adds an operation to the history.
func (r *run) record(operation op) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.ops = append(r.ops, operation)
}

// fail records a failure that the run found itself, such as a page of another revision.
func (r *run) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.failures = append(r.failures, err)
}

// addSession adds a session of a watch to the history.
func (r *run) addSession(name string, recorded session) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.watches[name] = append(r.watches[name], recorded)
}

// storeSessions returns the number of the ended sessions of the watch of each store.
func (r *run) storeSessions() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()

	counts := map[string]int{}
	for _, s := range r.servers {
		counts[s.name+"/store"] = len(r.watches[s.name+"/store"])
	}

	return counts
}

// resumed waits up to resumeWait until the watch of each store ended a session after before, and tells whether it did.
func (r *run) resumed(ctx context.Context, before map[string]int) bool {
	deadline := time.Now().Add(resumeWait)

	for {
		ended := true

		for name, count := range r.storeSessions() {
			ended = ended && count > before[name]
		}

		if ended || time.Now().After(deadline) || ctx.Err() != nil {
			return ended
		}

		sleep(ctx, retryDelay)
	}
}

// startWatches starts the reference watch, and a watch of the store and of the watch cache of each apiserver.
func (r *run) startWatches(ctx context.Context) {
	names := []string{referenceWatch}
	for _, s := range r.servers {
		names = append(names, s.name+"/store", s.name+"/cache")
	}

	for _, name := range names {
		r.last[name] = &atomic.Int64{}
		r.last[name].Store(r.start)
	}

	r.watchers.Go(func() {
		defer GinkgoRecover()

		r.watchReference(ctx)
	})

	for _, s := range r.servers {
		r.watchers.Go(func() {
			defer GinkgoRecover()

			r.watchStorage(ctx, s.name+"/store", s.store, false)
		})

		r.watchers.Go(func() {
			defer GinkgoRecover()

			r.watchStorage(ctx, s.name+"/cache", s.cacher, true)
		})
	}
}

// watchReference records the writes of the database, and watches again from its last revision after an error.
func (r *run) watchReference(ctx context.Context) {
	after := r.start

	for ctx.Err() == nil {
		recorded := session{start: after}

		var failure error

		for event, err := range r.reference.Watch(ctx, after) {
			if err != nil {
				failure = err

				break
			}

			committed, err := commitOfEvent(event)
			if err != nil {
				failure = err

				break
			}

			recorded.events = append(recorded.events, committed)
			after = committed.revision
			r.last[referenceWatch].Store(after)
		}

		r.addSession(referenceWatch, recorded)

		if ctx.Err() == nil && failure != nil && !isTransient(failure) {
			r.fail(fmt.Errorf(
				"the reference watch cannot continue after the revision %d, so the history is not complete: %w",
				after,
				failure,
			))

			return
		}

		sleep(ctx, retryDelay)
	}
}

// isTransient reports whether the reference watch can watch again after err: not after ErrTooOld or a decode error.
func isTransient(err error) bool {
	return !strings.Contains(err.Error(), sharederrors.ErrTooOld.Error()) && !strings.Contains(err.Error(), "decode")
}

// watchStorage records the sessions of a watch until ctx ends, and lists after a 410 of the cache or empty sessions.
func (r *run) watchStorage(ctx context.Context, name string, from storage.Interface, relistOnGone bool) {
	after := r.start
	relisted := false
	empty := 0

	for ctx.Err() == nil {
		recorded, started, err := r.watchSession(ctx, name, from, after)
		recorded.relisted = relisted
		r.addSession(name, recorded)

		after = recorded.last()
		relisted = false

		switch {
		case len(recorded.events) > 0:
			empty = 0
		case started:
			empty++
		}

		gone := false

		if err != nil {
			gone = apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
		}

		mustRelist := (relistOnGone && gone) || empty >= emptySessions

		if ctx.Err() == nil && mustRelist {
			after = r.relist(ctx, name, from)
			relisted = true
			empty = 0

			r.last[name].Store(after)
		}

		sleep(ctx, retryDelay)
	}
}

// watchSession records one watch from the revision after, tells whether it started, and returns the error at its end.
func (r *run) watchSession(
	ctx context.Context,
	name string,
	from storage.Interface,
	after int64,
) (session, bool, error) {
	recorded := session{start: after}

	podWatch, err := from.Watch(ctx, prefix, storage.ListOptions{
		ResourceVersion: strconv.FormatInt(after, 10),
		Recursive:       true,
		Predicate:       storage.Everything,
	})
	if err != nil {
		return recorded, false, err
	}
	defer podWatch.Stop()

	for event := range podWatch.ResultChan() {
		switch event.Type {
		case watch.Added, watch.Modified, watch.Deleted:
			committed, err := commitOfObject(event.Type, event.Object)
			if err != nil {
				r.fail(fmt.Errorf("the watch %s: %w", name, err))

				return recorded, true, err
			}

			recorded.events = append(recorded.events, committed)
			r.last[name].Store(committed.revision)
		case watch.Error:
			return recorded, true, apierrors.FromObject(event.Object)
		default:
		}
	}

	return recorded, true, nil
}

// relist lists the storage again until the list succeeds or ctx ends, records it, and returns its revision.
func (r *run) relist(ctx context.Context, name string, from storage.Interface) int64 {
	for {
		operation := op{
			client: name,
			path:   "relist",
			kind:   opList,
			mode:   readConsistent,
			start:  r.now(),
		}

		list := &example.PodList{}
		err := from.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list)

		operation.end = r.now()

		if err == nil || ctx.Err() != nil {
			operation.revision = revisionOf(list.ResourceVersion)
			operation.items = itemsOf(list.Items)
			operation.keys = keysOf(list.Items)
			r.recordRead(operation, err)

			return operation.revision
		}

		r.recordRead(operation, err)
		sleep(ctx, retryDelay)
	}
}

// startTraffic starts the writers and the readers of each apiserver.
func (r *run) startTraffic(ctx context.Context) {
	for i, s := range r.servers {
		next := r.servers[(i+1)%len(r.servers)]

		for w := range writers {
			client := fmt.Sprintf("%s/w%d", s.name, w)
			rng := newRand(client)

			r.traffic.Go(func() {
				defer GinkgoRecover()

				for ctx.Err() == nil {
					r.write(ctx, s, client, rng)
				}
			})
		}

		for n := range readers {
			client := fmt.Sprintf("%s/r%d", s.name, n)
			rng := newRand(client)

			r.traffic.Go(func() {
				defer GinkgoRecover()

				for ctx.Err() == nil {
					r.read(ctx, s, next, client, rng)
				}
			})
		}
	}
}

// newRand returns the random numbers of a client, from the seed of Ginkgo and the name of the client.
func newRand(client string) *rand.Rand {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(client))

	return rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), hash.Sum64()))
}

// write does one random write through the watch cache of an apiserver, as a handler does, and records it.
func (r *run) write(ctx context.Context, apiserver *server, client string, rng *rand.Rand) {
	operation := op{
		client: client,
		key:    r.keys[rng.IntN(len(r.keys))],
		start:  r.now(),
	}
	out := &example.Pod{}

	var err error

	switch rng.IntN(4) {
	case 0:
		operation.kind = opCreate
		operation.token = r.token(client)
		err = apiserver.cacher.Create(ctx, operation.key, newPod(operation.key, operation.token), out, 0)
	case 1:
		operation.kind = opDelete
		err = apiserver.cacher.Delete(
			ctx,
			operation.key,
			out,
			nil,
			storage.ValidateAllObjectFunc,
			nil,
			storage.DeleteOptions{},
		)
	default:
		operation.kind = opUpdate
		operation.token = r.token(client)

		update := storage.SimpleUpdate(func(in runtime.Object) (runtime.Object, error) {
			pod, ok := in.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", in)
			}

			pod.Labels = map[string]string{tokenLabel: operation.token, prevLabel: pod.Labels[tokenLabel]}

			return pod, nil
		})
		err = apiserver.cacher.GuaranteedUpdate(ctx, operation.key, out, false, nil, update, nil)
	}

	operation.end = r.now()

	if err != nil {
		operation.err = err.Error()

		switch {
		case storage.IsExist(err) || storage.IsNotFound(err):
			operation.outcome = outcomeRefused
		case r.backend.unsent(err):
			operation.outcome = outcomeUnsent
		default:
			operation.outcome = outcomeUnknown
		}

		r.record(operation)

		return
	}

	operation.outcome = outcomeDone
	operation.revision = revisionOf(out.ResourceVersion)
	r.written.Store(max(r.written.Load(), operation.revision))

	switch operation.kind {
	case opUpdate:
		operation.prev = out.Labels[prevLabel]
	case opDelete:
		operation.prev = out.Labels[tokenLabel]
	default:
	}

	r.record(operation)
}

// token returns a new token of a client.
func (r *run) token(client string) string {
	return client + "-" + strconv.FormatInt(r.tokens.Add(1), 10)
}

// read does one random read of the apiserver through the store or the watch cache, and records it.
func (r *run) read(ctx context.Context, apiserver, next *server, client string, rng *rand.Rand) {
	operation := op{
		client: client,
		kind:   opList,
		mode:   readConsistent,
		start:  r.now(),
	}

	var (
		list *example.PodList
		err  error
	)

	switch rng.IntN(7) {
	case 0:
		operation.path = "store get"
		operation.kind = opGet
		operation.key = r.keys[rng.IntN(len(r.keys))]
		operation.found, operation.item, err = get(ctx, apiserver.store, operation.key, "")
	case 1:
		operation.path = "cache get at 0"
		operation.kind = opGet
		operation.key = r.keys[rng.IntN(len(r.keys))]
		operation.mode = readCached
		operation.found, operation.item, err = get(ctx, apiserver.cacher, operation.key, "0")
	case 2:
		operation.path = "cache list"
		list, err = getList(ctx, apiserver.cacher, storage.ListOptions{})
	case 3:
		operation.path = "cache list at 0"
		operation.mode = readCached
		list, err = getList(ctx, apiserver.cacher, storage.ListOptions{ResourceVersion: "0"})
	case 4:
		operation.path = "store exact list"
		operation.mode = readExact
		operation.requested = max(r.start, r.written.Load()-rng.Int64N(recentRevisions))
		list, err = getList(ctx, apiserver.store, storage.ListOptions{
			ResourceVersion:      strconv.FormatInt(operation.requested, 10),
			ResourceVersionMatch: metav1.ResourceVersionMatchExact,
		})
	case 5:
		operation.path = "store paged list"
		list, err = r.pagedList(ctx, apiserver.store, next.store)
	default:
		operation.path = "cache paged list"
		list, err = r.pagedList(ctx, apiserver.cacher, next.cacher)
	}

	operation.end = r.now()

	if list != nil {
		operation.revision = revisionOf(list.ResourceVersion)
		operation.items = itemsOf(list.Items)
		operation.keys = keysOf(list.Items)
	}

	r.recordRead(operation, err)
}

// recordRead records a read with its error. A get with no object is done. A read that failed gets the outcome refused.
func (r *run) recordRead(operation op, err error) {
	if err != nil {
		operation.outcome = outcomeRefused
		operation.err = err.Error()
	}

	r.record(operation)
}

// get reads the object of key, and returns its version. It reports no object with no error.
func get(ctx context.Context, from storage.Interface, key, resourceVersion string) (bool, itemState, error) {
	pod := &example.Pod{}

	err := from.Get(ctx, key, storage.GetOptions{ResourceVersion: resourceVersion}, pod)
	if err != nil {
		if storage.IsNotFound(err) {
			return false, itemState{}, nil
		}

		return false, itemState{}, err
	}

	return true, itemState{revision: revisionOf(pod.ResourceVersion), token: pod.Labels[tokenLabel]}, nil
}

// getList lists the Pods of all the keys with the options.
func getList(ctx context.Context, from storage.Interface, opts storage.ListOptions) (*example.PodList, error) {
	opts.Recursive = true
	opts.Predicate = storage.Everything

	list := &example.PodList{}
	if err := from.GetList(ctx, prefix, opts, list); err != nil {
		return nil, err
	}

	return list, nil
}

// pagedList lists the Pods in pages from first and then from rest, and fails a page with another revision.
func (r *run) pagedList(ctx context.Context, first, rest storage.Interface) (*example.PodList, error) {
	options := storage.ListOptions{
		Recursive: true,
		Predicate: storage.SelectionPredicate{
			Label: labels.Everything(),
			Field: fields.Everything(),
			Limit: pageSize,
		},
	}

	page := &example.PodList{}
	if err := first.GetList(ctx, prefix, options, page); err != nil {
		return nil, err
	}

	all := &example.PodList{ListMeta: metav1.ListMeta{ResourceVersion: page.ResourceVersion}, Items: page.Items}

	for page.Continue != "" {
		options.Predicate.Continue = page.Continue
		page = &example.PodList{}

		if err := rest.GetList(ctx, prefix, options, page); err != nil {
			return nil, fmt.Errorf("failed to continue a list at the revision %s: %w", all.ResourceVersion, err)
		}

		if page.ResourceVersion != all.ResourceVersion {
			err := fmt.Errorf(
				"a page of a list has the revision %s, and the first page %s",
				page.ResourceVersion,
				all.ResourceVersion,
			)
			r.fail(err)

			return nil, err
		}

		all.Items = append(all.Items, page.Items...)
	}

	return all, nil
}

// fault is one failure of the database.
type fault struct {
	// name names the failure in the report.
	name string

	// inject injects the failure, and returns a detail for the report.
	inject func(ctx context.Context, testRun *run) (string, error)
}

// injectFaults injects rounds of the failures of the backend, and waits after each one until the database serves again.
func (r *run) injectFaults(ctx context.Context, rounds int) {
	GinkgoHelper()

	for round := range rounds {
		for _, f := range r.backend.faults() {
			sleep(ctx, faultGap)

			at := r.now()
			detail, err := f.inject(ctx, r)
			Expect(err).NotTo(HaveOccurred(), "failed to %s", f.name)

			healthCtx, cancel := context.WithTimeout(ctx, healthTimeout)
			err = r.backend.waitHealthy(healthCtx)

			cancel()
			Expect(err).NotTo(HaveOccurred(), "after %s", f.name)

			healthyAfter := (r.now() - at).Round(time.Millisecond)
			report := fmt.Sprintf(
				"round %d at %v: %s (%s), healthy after %v",
				round+1,
				at.Round(time.Millisecond),
				f.name,
				detail,
				healthyAfter,
			)

			r.mu.Lock()
			r.faults = append(r.faults, report)
			r.mu.Unlock()
		}
	}

	sleep(ctx, faultGap)
}

// catchUp waits a second for the last writes, then until each watch has the last commit, and returns its revision.
func (r *run) catchUp(ctx context.Context) int64 {
	GinkgoHelper()

	sleep(ctx, time.Second)

	var final int64

	readFinal := func() error {
		var err error

		final, err = r.reference.Revision(ctx)

		return err
	}

	Eventually(readFinal).
		WithTimeout(time.Minute).
		Should(Succeed())

	watchesBehind := func() map[string]int64 {
		behind := map[string]int64{}

		for name, last := range r.last {
			if revision := last.Load(); revision < final {
				behind[name] = revision
			}
		}

		return behind
	}

	Eventually(watchesBehind).
		WithTimeout(catchUpTimeout).
		WithPolling(retryDelay).
		Should(BeEmpty(), "the watches that do not have the revision %d", final)

	return final
}

// history returns the history of the run up to the revision final. The commits are the events of the reference watch.
func (r *run) history(final int64) *history {
	r.mu.Lock()
	defer r.mu.Unlock()

	runHistory := &history{
		start:     r.start,
		initial:   r.initial,
		ops:       r.ops,
		watches:   map[string][]session{},
		resumable: map[string]bool{},
	}

	for _, s := range r.servers {
		runHistory.resumable[s.name+"/store"] = true
	}

	for _, s := range r.watches[referenceWatch] {
		for _, c := range s.events {
			if c.revision <= final {
				runHistory.commits = append(runHistory.commits, c)
			}
		}
	}

	for name, sessions := range r.watches {
		for _, s := range sessions {
			if s.start > final {
				continue
			}

			afterFinal := func(committed commit) bool { return committed.revision > final }
			s.events = slices.DeleteFunc(slices.Clone(s.events), afterFinal)
			runHistory.watches[name] = append(runHistory.watches[name], s)
		}
	}

	return runHistory
}

// summary describes the failures, the commits, the outcomes and the watch sessions of a run.
func (r *run) summary(runHistory *history) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var report strings.Builder

	fmt.Fprintf(
		&report,
		"%d apiservers, revisions %d to %d: %d commits in %v\n",
		len(r.servers),
		runHistory.start,
		runHistory.last(),
		len(runHistory.commits),
		r.now().Round(time.Second),
	)

	for _, f := range r.faults {
		fmt.Fprintf(&report, "  failure: %s\n", f)
	}

	for _, s := range r.servers {
		fmt.Fprintf(
			&report,
			"  consistency checks of %s: %d %s, %d %s, %d %s\n",
			s.name,
			r.checks[s.name][checkCompared],
			checkCompared,
			r.checks[s.name][checkComparedAgain],
			checkComparedAgain,
			r.checks[s.name][checkSkipped],
			checkSkipped,
		)
	}

	counts := map[string]int{}
	causes := map[string]int{}

	for _, o := range runHistory.ops {
		name := o.kind.String()
		if !o.kind.isWrite() {
			name = o.path
		}

		name += " " + o.outcome.String()
		counts[name]++

		if cause := digits.ReplaceAllString(o.err, "N"); cause != "" {
			causes[name+": "+cause[:min(len(cause), causeLength)]]++
		}
	}

	for _, name := range slices.Sorted(maps.Keys(counts)) {
		fmt.Fprintf(&report, "  %s: %d\n", name, counts[name])
	}

	for _, cause := range slices.Sorted(maps.Keys(causes)) {
		fmt.Fprintf(&report, "  cause: %d x %s\n", causes[cause], cause)
	}

	for _, name := range slices.Sorted(maps.Keys(runHistory.watches)) {
		sessions := runHistory.watches[name]
		relisted := 0
		events := 0

		var skipped int64

		for i, s := range sessions {
			events += len(s.events)
			if s.relisted && i > 0 {
				relisted++
				skipped += s.start - sessions[i-1].last()
			}
		}

		fmt.Fprintf(
			&report,
			"  watch %s: %d sessions, %d after a list, %d events, %d commits skipped behind the lists\n",
			name,
			len(sessions),
			relisted,
			events,
			skipped,
		)
	}

	return report.String()
}

// commitOfEvent returns the commit of an event of the driver.
func commitOfEvent(event mvcc.Event) (commit, error) {
	obj, err := runtime.Decode(codec, event.Value)
	if err != nil {
		return commit{}, fmt.Errorf("failed to decode the value of the revision %d: %w", event.Revision, err)
	}

	pod, ok := obj.(*example.Pod)
	if !ok {
		return commit{}, fmt.Errorf("the value of the revision %d is not a Pod: %T", event.Revision, obj)
	}

	return newCommit(event.Type, event.Revision, event.Key, pod), nil
}

// commitOfObject returns the commit of an event of a watch of the storage layer, also of an object of the watch cache.
func commitOfObject(eventType watch.EventType, obj runtime.Object) (commit, error) {
	if cacheable, ok := obj.(runtime.CacheableObject); ok {
		obj = cacheable.GetObject()
	}

	pod, ok := obj.(*example.Pod)
	if !ok {
		return commit{}, fmt.Errorf("an event %s has no Pod: %T", eventType, obj)
	}

	return newCommit(eventType, revisionOf(pod.ResourceVersion), keyOf(pod), pod), nil
}

// newCommit returns the commit of a write of pod.
func newCommit(eventType watch.EventType, revision int64, key string, pod *example.Pod) commit {
	committed := commit{
		revision: revision,
		kind:     eventType,
		key:      key,
		token:    pod.Labels[tokenLabel],
	}
	if eventType == watch.Modified {
		committed.prev = pod.Labels[prevLabel]
	}

	return committed
}

// newPod returns the Pod of key with a token.
func newPod(key, token string) *example.Pod {
	return &example.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      path.Base(key),
			Labels:    map[string]string{tokenLabel: token},
		},
	}
}

// keyOf returns the key of a Pod.
func keyOf(pod *example.Pod) string {
	return prefix + pod.Namespace + "/" + pod.Name
}

// keysOf returns the keys of the Pods of a list, in the order of the list.
func keysOf(pods []example.Pod) []string {
	keys := make([]string, 0, len(pods))
	for i := range pods {
		keys = append(keys, keyOf(&pods[i]))
	}

	return keys
}

// itemsOf returns the version of each Pod of a list.
func itemsOf(pods []example.Pod) map[string]itemState {
	items := map[string]itemState{}

	for i := range pods {
		items[keyOf(&pods[i])] = itemState{
			revision: revisionOf(pods[i].ResourceVersion),
			token:    pods[i].Labels[tokenLabel],
		}
	}

	return items
}

// revisionOf returns the revision of a resourceVersion, or -1, which fails the checks, when it is not a number.
func revisionOf(resourceVersion string) int64 {
	revision, err := strconv.ParseInt(resourceVersion, 10, 64)
	if err != nil {
		return -1
	}

	return revision
}

// prefixEnd returns the first key after the keys with prefix.
func prefixEnd(prefix string) string {
	return prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
}

// sleep waits for the duration, or until ctx ends.
func sleep(ctx context.Context, duration time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(duration):
	}
}
