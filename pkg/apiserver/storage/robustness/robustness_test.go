package robustness

import (
	"context"
	"errors"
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
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/conformance"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The robustness tests run the storage layer of the apiserver on a replica set of three members of MongoDB, and
// inject failures: a step-down, a paused primary, killed change streams, restarts, and a transaction that a dead
// process leaves. Clients write and read through the watch cache and the store, and watches record each event. Then
// the checks of history_test.go check the history. The robustness tests of etcd and the tests of kine and k8s-dqlite
// do the same.

const (
	// keyCount is the number of the keys of a run. Few keys give many conflicts.
	keyCount = 16

	// writers and readers are the numbers of the clients of each apiserver.
	writers = 4
	readers = 2

	// pageSize is the limit of each page of a paged list.
	pageSize = 5

	// recentRevisions is the range of the revisions of an exact list: one of the last revisions of the run.
	recentRevisions = 64

	// clientTimeout is the timeout of the clients of MongoDB, as the default of --mongodb-timeout.
	clientTimeout = 10 * time.Second

	// faultGap is the time of the traffic before each failure, and pauseTime is the time of a paused primary.
	faultGap  = 3 * time.Second
	pauseTime = 5 * time.Second

	// stepDownSeconds is the time for which a primary that steps down does not stand for an election.
	stepDownSeconds = 10

	// healthTimeout is the longest wait for a healthy replica set after a failure. catchUpTimeout is the longest wait
	// for the watches at the end of a run.
	healthTimeout  = 2 * time.Minute
	catchUpTimeout = 2 * time.Minute

	// retryDelay is the wait before a watch starts again, and before a list again.
	retryDelay = 100 * time.Millisecond

	// emptySessions is the number of the sessions with no event after which a watch of the store lists again.
	emptySessions = 5

	// killAttempts is the largest number of the attempts to kill the cursors of the change streams. resumeWait is the
	// longest wait after one attempt for the end of a session of the watch of each store.
	killAttempts = 50
	resumeWait   = time.Second

	// causeLength is the length of the start of an error that the summary groups by.
	causeLength = 90

	// cacheCheckPeriod is the time between two consistency checks of each watch cache, as in the tests of the metric
	// of the checker in Kubernetes.
	cacheCheckPeriod = time.Second

	// roundsEnv sets the number of the rounds of the failures of a run. The default is one round.
	roundsEnv = "ROBUSTNESS_ROUNDS"

	// timeoutEnv sets the timeout of the clients of the apiservers, such as 2s. The default is clientTimeout. A short
	// timeout ends more writes with an unknown outcome during a failure.
	timeoutEnv = "ROBUSTNESS_CLIENT_TIMEOUT"

	// The labels of a value: its token, and the token of the version that an update replaced.
	tokenLabel = "token"
	prevLabel  = "prev"

	// prefix is the prefix of the keys of the Pods, and namespace is the namespace of the Pods.
	prefix    = "/pods/"
	namespace = "ns"

	// referenceWatch is the name of the watch of the driver that gives the commits.
	referenceWatch = "reference"
)

var _ = Describe("The storage layer on a MongoDB replica set with failures", Label("robustness"), Ordered, func() {
	var replicaSet *mongodbtest.ReplicaSet

	BeforeAll(func(ctx SpecContext) {
		var err error

		replicaSet, err = mongodbtest.StartReplicaSet(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)

		// The consistency checker of each watch cache runs during the failures, and a mismatch panics. The summary
		// counts the checks from the metric of the checker.
		DeferCleanup(conformance.CheckCaches(cacheCheckPeriod))
	})

	// The revision witness (history.check) and porcupine (history.checkLinearizable) check the same history. Porcupine
	// checks only the operations of one key. Thus a failure of the witness on a list, a watch or the order of two keys
	// is not a disagreement. A failure of porcupine with no error of the witness is a disagreement.
	DescribeTable("keeps dense revisions, exact watches, lists that are the fold of the events, and linearizable "+
		"reads and writes",
		func(ctx SpecContext, servers int) {
			r := newRun(ctx, replicaSet, servers)
			h := r.execute(ctx, rounds())

			witness := h.check()
			l := h.checkLinearizable(porcupineTimeout)

			// The error of porcupine comes first: the report of a long list of errors cuts the end.
			var errs []error

			if err := l.err(); err != nil {
				if len(witness) == 0 {
					err = fmt.Errorf("the witness and porcupine disagree: the witness finds no error, but %w", err)
				}

				errs = append(errs, fmt.Errorf("%w: %s", err, visualize(l)))
			}

			if r.checks["success"] == 0 {
				errs = append(errs, errors.New("the consistency checkers of the caches passed no check in the run"))
			}

			errs = append(errs, r.failures...)
			errs = append(errs, witness...)

			AddReportEntry("robustness run", r.summary(h, l))
			GinkgoWriter.Println(r.summary(h, l))

			Expect(errs).To(BeEmpty())
		},
		Entry("with one apiserver", 1),
		Entry("with two apiservers on separate clients", 2),
	)
})

// digits are the numbers in an error, such as a key or a revision. The summary groups the errors with no numbers.
var digits = regexp.MustCompile(`[0-9]+`)

// visualize writes the visualization of porcupine into a new folder of the temporary folder, and returns where it is.
// The folder stays after the run.
func visualize(l linearization) string {
	dir, err := os.MkdirTemp("", "robustness-porcupine-")
	if err != nil {
		return fmt.Sprintf("no visualization: %v", err)
	}

	path, err := l.visualize(dir)
	if err != nil {
		return fmt.Sprintf("no visualization: %v", err)
	}

	return "see the visualization " + path
}

// consistencyChecks returns the number of the consistency checks of the watch caches of the Pods, by their status.
func consistencyChecks() map[string]int {
	GinkgoHelper()

	counts, err := conformance.ConsistencyChecks("pods")
	Expect(err).NotTo(HaveOccurred())

	return counts
}

// timeout returns the timeout of the clients of the apiservers, from timeoutEnv.
func timeout() time.Duration {
	if d, err := time.ParseDuration(os.Getenv(timeoutEnv)); err == nil && d > 0 {
		return d
	}

	return clientTimeout
}

// rounds returns the number of the rounds of the failures of a run, from roundsEnv.
func rounds() int {
	if n, err := strconv.Atoi(os.Getenv(roundsEnv)); err == nil && n > 0 {
		return n
	}

	return 1
}

// server is one replica of the apiserver in a run: its own client of MongoDB, a driver, a store and a watch cache.
// cacher is the delegator of the watch cache, as the registry of the apiserver uses it.
type server struct {
	name   string
	store  *mvcc.Store
	cache  *cacherstorage.Cacher
	cacher *cacherstorage.CacheDelegator
}

// run is one robustness run on a new database: its apiservers, the reference watch, and the record of the history.
type run struct {
	replicaSet *mongodbtest.ReplicaSet
	database   string
	servers    []*server
	keys       []string

	// reference is the driver of the reference watch, on its own client.
	reference *mongodb.Driver

	// start is the revision before the clients start, and initial is the state then.
	start   int64
	initial map[string]itemState

	// clock is the start of the times of the operations.
	clock time.Time

	// written is the largest revision of a write that is done: the exact lists read before it.
	written atomic.Int64

	// tokens counts the tokens of the writes.
	tokens atomic.Int64

	// last is the last revision of each watch.
	last map[string]*atomic.Int64

	traffic, watchers sync.WaitGroup

	// mu guards the record: the operations, the sessions of the watches, the failures and the injected faults.
	mu       sync.Mutex
	ops      []op
	watches  map[string][]session
	failures []error
	faults   []string

	// checks counts the consistency checks of the watch caches in the run, by their status.
	checks map[string]int
}

// newRun returns a run with servers apiservers on a new database of the replica set.
func newRun(ctx context.Context, replicaSet *mongodbtest.ReplicaSet, servers int) *run {
	GinkgoHelper()

	r := &run{replicaSet: replicaSet, database: replicaSet.NewDatabase(), last: map[string]*atomic.Int64{},
		watches: map[string][]session{}}

	for i := range keyCount {
		r.keys = append(r.keys, fmt.Sprintf("%s%s/k%02d", prefix, namespace, i))
	}

	for i := range servers {
		r.servers = append(r.servers, r.newServer(ctx, string(rune('a'+i))))
	}

	reference, err := mongodb.Open(ctx, r.connect(ctx), r.database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(reference.Close)

	r.reference = reference

	return r
}

// connect returns a new client of the replica set, and disconnects it at the end of the spec.
func (r *run) connect(ctx context.Context) *mongo.Client {
	GinkgoHelper()

	client, err := mongodb.Connect(ctx, r.replicaSet.URI, timeout())
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() { Expect(mongodb.Disconnect(client)).To(Succeed()) })

	return client
}

// newServer returns an apiserver with its own client, driver and store. Its watch cache starts later.
func (r *run) newServer(ctx context.Context, name string) *server {
	GinkgoHelper()

	d, err := mongodb.Open(ctx, r.connect(ctx), r.database, "pods")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(d.Close)

	s, err := mvcc.New(d, mvcc.Config{Codec: codec, NewFunc: func() runtime.Object { return &example.Pod{} },
		ResourcePrefix: prefix, GroupResource: schema.GroupResource{Resource: "pods"}})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(s.Close)

	return &server{name: name, store: s}
}

// startCache starts the watch cache of the server, as the apiserver builds it, and waits until it is ready. It stops
// the cache at the end of the spec.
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

	s.cache, s.cacher = cacher, cacherstorage.NewCacheDelegator(cacher, s.store)
	DeferCleanup(func() {
		s.cacher.Stop()
		cacher.Stop()
	})

	waitCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()

	Expect(cacher.Wait(waitCtx)).To(Succeed())
}

// execute runs the clients and the watches with rounds rounds of the failures. It waits until each watch has each
// commit, and returns the history.
func (r *run) execute(ctx context.Context, rounds int) *history {
	GinkgoHelper()

	before := consistencyChecks()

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
	r.injectFaults(ctx, rounds)

	stopTraffic()
	r.traffic.Wait()

	final := r.catchUp(ctx)
	r.checkCaches(ctx)

	stopWatches()
	r.watchers.Wait()

	r.checks = consistencyChecks()
	for status, count := range before {
		r.checks[status] -= count
	}

	return r.history(final)
}

// checkCaches compares the watch cache of each apiserver with its store at the revision of the cache. It uses the
// consistency checker of the cache, as the gate DetectCacheInconsistency does.
func (r *run) checkCaches(ctx context.Context) {
	for _, s := range r.servers {
		digests, err := consistency.NewChecker(prefix, schema.GroupResource{Resource: "pods"},
			func() runtime.Object { return &example.PodList{} }, s.cache, s.store).CalculateDigests(ctx)

		switch {
		case err != nil:
			r.fail(fmt.Errorf("the consistency check of the cache of %s failed: %w", s.name, err))
		case digests.CacheDigest != digests.EtcdDigest || digests.DiffDetail != nil:
			r.fail(fmt.Errorf("the cache of %s differs from its store at the revision %s: %+v", s.name,
				digests.ResourceVersion, digests))
		}
	}
}

// seed creates the first half of the keys through the store of the first apiserver. The state after it is the start
// of the run. Each driver then reads that state, so that each watch can start there.
func (r *run) seed(ctx context.Context) {
	GinkgoHelper()

	for i, key := range r.keys[:keyCount/2] {
		Expect(r.servers[0].store.Create(ctx, key, newPod(key, "seed-"+strconv.Itoa(i)), &example.Pod{}, 0)).
			To(Succeed())
	}

	for i, s := range r.servers {
		list := &example.PodList{}
		Expect(s.store.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything},
			list)).To(Succeed())

		if i == 0 {
			r.start, r.initial = revisionOf(list.ResourceVersion), itemsOf(list.Items)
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
func (r *run) record(o op) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.ops = append(r.ops, o)
}

// fail records a failure that the run found itself, such as a page of another revision.
func (r *run) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.failures = append(r.failures, err)
}

// addSession adds a session of a watch to the history.
func (r *run) addSession(name string, s session) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.watches[name] = append(r.watches[name], s)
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

// resumed waits up to resumeWait until the watch of each store ended a session after before. Such a watch then
// watches again from its last revision.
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

// watchReference records the writes of the database with a watch of a driver on its own client. After an error, it
// watches again from its last revision. It cannot list again: then the history is not complete, and the run fails.
func (r *run) watchReference(ctx context.Context) {
	after := r.start

	for ctx.Err() == nil {
		s := session{start: after}

		var failure error

		for e, err := range r.reference.Watch(ctx, after) {
			if err != nil {
				failure = err

				break
			}

			c, err := commitOfEvent(e)
			if err != nil {
				failure = err

				break
			}

			s.events = append(s.events, c)
			after = c.revision
			r.last[referenceWatch].Store(after)
		}

		r.addSession(referenceWatch, s)

		if ctx.Err() == nil && failure != nil && !isTransient(failure) {
			r.fail(fmt.Errorf("the reference watch cannot continue after the revision %d, so the history is not "+
				"complete: %w", after, failure))

			return
		}

		sleep(ctx, retryDelay)
	}
}

// isTransient reports whether the reference watch can watch again after err. Only a revision that is too old, or an
// event that does not decode, stops it.
func isTransient(err error) bool {
	return !strings.Contains(err.Error(), mvcc.ErrTooOld.Error()) && !strings.Contains(err.Error(), "decode")
}

// watchStorage records the sessions of a watch of a store or of a watch cache, until ctx ends. At the end of a
// session, it watches again from its last revision. It lists again when the watch cache refuses that revision with
// the status 410, and after emptySessions sessions with no event. A store ends each watch with 410 at each error of
// its driver, so a watch of the store watches again first.
func (r *run) watchStorage(ctx context.Context, name string, from storage.Interface, relistOnGone bool) {
	after, relisted, empty := r.start, false, 0

	for ctx.Err() == nil {
		s, err := r.watchSession(ctx, name, from, after)
		s.relisted = relisted
		r.addSession(name, s)

		after, relisted = s.last(), false

		if len(s.events) > 0 {
			empty = 0
		} else {
			empty++
		}

		gone := apierrors.IsResourceExpired(err) || apierrors.IsGone(err)

		if ctx.Err() == nil && ((relistOnGone && gone) || empty >= emptySessions) {
			after, relisted, empty = r.relist(ctx, name, from), true, 0
			r.last[name].Store(after)
		}

		sleep(ctx, retryDelay)
	}
}

// watchSession records the events of one watch from the revision after, until the watch ends. It returns the error
// that ended the watch, or nil when the watch closed.
func (r *run) watchSession(ctx context.Context, name string, from storage.Interface, after int64) (session, error) {
	s := session{start: after}

	w, err := from.Watch(ctx, prefix, storage.ListOptions{ResourceVersion: strconv.FormatInt(after, 10),
		Recursive: true, Predicate: storage.Everything})
	if err != nil {
		return s, err
	}
	defer w.Stop()

	for e := range w.ResultChan() {
		switch e.Type {
		case watch.Added, watch.Modified, watch.Deleted:
			c, err := commitOfObject(e.Type, e.Object)
			if err != nil {
				r.fail(fmt.Errorf("the watch %s: %w", name, err))

				return s, err
			}

			s.events = append(s.events, c)
			r.last[name].Store(c.revision)
		case watch.Error:
			return s, apierrors.FromObject(e.Object)
		default:
		}
	}

	return s, nil
}

// relist lists the storage again with a consistent list until the list succeeds or ctx ends. It records the list,
// and returns its revision: the start of the next session.
func (r *run) relist(ctx context.Context, name string, from storage.Interface) int64 {
	for {
		o := op{client: name, path: "relist", kind: opList, mode: readConsistent, start: r.now()}

		list := &example.PodList{}
		err := from.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: storage.Everything}, list)

		o.end = r.now()

		if err == nil || ctx.Err() != nil {
			o.revision, o.items, o.keys = revisionOf(list.ResourceVersion), itemsOf(list.Items), keysOf(list.Items)
			r.recordRead(o, err)

			return o.revision
		}

		r.recordRead(o, err)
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
	h := fnv.New64a()
	_, _ = h.Write([]byte(client))

	return rand.New(rand.NewPCG(uint64(GinkgoRandomSeed()), h.Sum64()))
}

// write does one write through the watch cache of an apiserver, as a handler of the apiserver does, and records it. A
// create or an update has a new token, and an update also has the token of the version that it replaced.
func (r *run) write(ctx context.Context, s *server, client string, rng *rand.Rand) {
	o := op{client: client, key: r.keys[rng.IntN(len(r.keys))], start: r.now()}
	out := &example.Pod{}

	var err error

	switch rng.IntN(4) {
	case 0:
		o.kind, o.token = opCreate, r.token(client)
		err = s.cacher.Create(ctx, o.key, newPod(o.key, o.token), out, 0)
	case 1:
		o.kind = opDelete
		err = s.cacher.Delete(ctx, o.key, out, nil, storage.ValidateAllObjectFunc, nil, storage.DeleteOptions{})
	default:
		o.kind, o.token = opUpdate, r.token(client)
		err = s.cacher.GuaranteedUpdate(ctx, o.key, out, false, nil, storage.SimpleUpdate(
			func(in runtime.Object) (runtime.Object, error) {
				pod, ok := in.(*example.Pod)
				if !ok {
					return nil, fmt.Errorf("not a Pod: %T", in)
				}

				pod.Labels = map[string]string{tokenLabel: o.token, prevLabel: pod.Labels[tokenLabel]}

				return pod, nil
			}), nil)
	}

	o.end = r.now()

	switch {
	case err == nil:
		o.outcome, o.revision = outcomeDone, revisionOf(out.ResourceVersion)
		r.written.Store(max(r.written.Load(), o.revision))

		// An update returns its new version, with the token of the version that it replaced. A delete returns the
		// version that it deleted.
		switch o.kind {
		case opUpdate:
			o.prev = out.Labels[prevLabel]
		case opDelete:
			o.prev = out.Labels[tokenLabel]
		default:
		}
	case storage.IsExist(err) || storage.IsNotFound(err):
		o.outcome, o.err = outcomeRefused, err.Error()
	default:
		o.outcome, o.err = outcomeUnknown, err.Error()
	}

	r.record(o)
}

// token returns a new token of a client.
func (r *run) token(client string) string {
	return client + "-" + strconv.FormatInt(r.tokens.Add(1), 10)
}

// read does one read of a client, and records it. The reads are the reads of the apiserver:
//   - a consistent get of the store;
//   - a get and a list of the watch cache at any revision;
//   - a consistent list of the watch cache;
//   - an exact list of the store at an older revision;
//   - paged lists that another apiserver continues.
func (r *run) read(ctx context.Context, s, next *server, client string, rng *rand.Rand) {
	o := op{client: client, kind: opList, mode: readConsistent, start: r.now()}

	var (
		list *example.PodList
		err  error
	)

	switch rng.IntN(7) {
	case 0:
		o.path, o.kind, o.key = "store get", opGet, r.keys[rng.IntN(len(r.keys))]
		o.found, o.item, err = get(ctx, s.store, o.key, "")
	case 1:
		o.path, o.kind, o.key, o.mode = "cache get at 0", opGet, r.keys[rng.IntN(len(r.keys))], readCached
		o.found, o.item, err = get(ctx, s.cacher, o.key, "0")
	case 2:
		o.path = "cache list"
		list, err = getList(ctx, s.cacher, storage.ListOptions{})
	case 3:
		o.path, o.mode = "cache list at 0", readCached
		list, err = getList(ctx, s.cacher, storage.ListOptions{ResourceVersion: "0"})
	case 4:
		o.path, o.mode = "store exact list", readExact
		o.requested = max(r.start, r.written.Load()-rng.Int64N(recentRevisions))
		list, err = getList(ctx, s.store, storage.ListOptions{ResourceVersion: strconv.FormatInt(o.requested, 10),
			ResourceVersionMatch: metav1.ResourceVersionMatchExact})
	case 5:
		o.path = "store paged list"
		list, err = r.pagedList(ctx, s.store, next.store)
	default:
		o.path = "cache paged list"
		list, err = r.pagedList(ctx, s.cacher, next.cacher)
	}

	o.end = r.now()

	if list != nil {
		o.revision, o.items, o.keys = revisionOf(list.ResourceVersion), itemsOf(list.Items), keysOf(list.Items)
	}

	r.recordRead(o, err)
}

// recordRead records a read with its error. A get with no object is done. A read that failed is refused.
func (r *run) recordRead(o op, err error) {
	if err != nil {
		o.outcome, o.err = outcomeRefused, err.Error()
	}

	r.record(o)
}

// get reads the object of key, and returns its version. It reports no object with no error.
func get(ctx context.Context, from storage.Interface, key, resourceVersion string) (bool, itemState, error) {
	pod := &example.Pod{}

	err := from.Get(ctx, key, storage.GetOptions{ResourceVersion: resourceVersion}, pod)

	switch {
	case storage.IsNotFound(err):
		return false, itemState{}, nil
	case err != nil:
		return false, itemState{}, err
	default:
		return true, itemState{revision: revisionOf(pod.ResourceVersion), token: pod.Labels[tokenLabel]}, nil
	}
}

// getList lists the Pods of all the keys with the options.
func getList(ctx context.Context, from storage.Interface, opts storage.ListOptions) (*example.PodList, error) {
	opts.Recursive, opts.Predicate = true, storage.Everything

	list := &example.PodList{}
	if err := from.GetList(ctx, prefix, opts, list); err != nil {
		return nil, err
	}

	return list, nil
}

// pagedList lists the Pods in pages of pageSize: the first page from first, and the other pages from rest with the
// continue token. Each page must have the revision of the first page.
func (r *run) pagedList(ctx context.Context, first, rest storage.Interface) (*example.PodList, error) {
	predicate := storage.SelectionPredicate{Label: labels.Everything(), Field: fields.Everything(), Limit: pageSize}

	page := &example.PodList{}
	if err := first.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: predicate}, page); err != nil {
		return nil, err
	}

	all := &example.PodList{ListMeta: metav1.ListMeta{ResourceVersion: page.ResourceVersion}, Items: page.Items}

	for page.Continue != "" {
		predicate.Continue, page = page.Continue, &example.PodList{}

		if err := rest.GetList(ctx, prefix, storage.ListOptions{Recursive: true, Predicate: predicate},
			page); err != nil {
			return nil, fmt.Errorf("failed to continue a list at the revision %s: %w", all.ResourceVersion, err)
		}

		if page.ResourceVersion != all.ResourceVersion {
			err := fmt.Errorf("a page of a list has the revision %s, and the first page %s", page.ResourceVersion,
				all.ResourceVersion)
			r.fail(err)

			return nil, err
		}

		all.Items = append(all.Items, page.Items...)
	}

	return all, nil
}

// fault is one failure of the replica set. inject returns a detail for the report.
type fault struct {
	name   string
	inject func(ctx context.Context, r *run) (string, error)
}

// faults are the failures of one round, in their order.
var faults = []fault{
	{name: "step down the primary", inject: func(ctx context.Context, r *run) (string, error) {
		primary, err := r.replicaSet.Primary(ctx)
		if err != nil {
			return "", err
		}

		return fmt.Sprintf("member %d", primary), r.replicaSet.StepDown(ctx, stepDownSeconds)
	}},
	{name: "pause the primary", inject: func(ctx context.Context, r *run) (string, error) {
		primary, err := r.replicaSet.Primary(ctx)
		if err != nil {
			return "", err
		}

		if err := r.replicaSet.Pause(ctx, primary); err != nil {
			return "", err
		}

		sleep(ctx, pauseTime)

		return fmt.Sprintf("member %d for %v", primary, pauseTime),
			r.replicaSet.Unpause(context.WithoutCancel(ctx), primary)
	}},
	// After an earlier failure, a watch can have no change stream for a moment, and a kill can miss a cursor. Thus the
	// kill runs again until the watch of each store ended its session and watches again. Then each round checks that a
	// watch of the store resumes at its last revision and never lists again.
	{name: "kill the cursors of the change streams", inject: func(ctx context.Context, r *run) (string, error) {
		before := r.storeSessions()
		killed := 0

		var errs []error

		for attempt := 1; attempt <= killAttempts; attempt++ {
			n, err := r.replicaSet.KillChangeStreams(ctx, r.database)
			killed += n

			if err != nil {
				errs = append(errs, err)
			}

			if !r.resumed(ctx, before) {
				continue
			}

			detail := fmt.Sprintf("%d cursors in %d kills, and the watch of each store resumed", killed, attempt)
			if len(errs) > 0 {
				detail += fmt.Sprintf("; %d kills with an error: %s", len(errs),
					strings.ReplaceAll(errors.Join(errs...).Error(), "\n", "; "))
			}

			return detail, nil
		}

		return fmt.Sprintf("%d cursors", killed), fmt.Errorf("a watch of a store did not resume after %d kills: %w",
			killAttempts, errors.Join(errs...))
	}},
	{name: "restart a secondary", inject: func(ctx context.Context, r *run) (string, error) {
		primary, err := r.replicaSet.Primary(ctx)
		if err != nil {
			return "", err
		}

		secondary := (primary + 1) % 3

		return fmt.Sprintf("member %d", secondary), r.replicaSet.Restart(ctx, secondary)
	}},
	{name: "restart the primary", inject: func(ctx context.Context, r *run) (string, error) {
		primary, err := r.replicaSet.Primary(ctx)
		if err != nil {
			return "", err
		}

		return fmt.Sprintf("member %d", primary), r.replicaSet.Restart(ctx, primary)
	}},
	// A process dies after the increment of the counter in its transaction: the writes of each apiserver wait until
	// the server ends the transaction.
	{name: "abandon a transaction that holds the counter", inject: func(ctx context.Context, r *run) (string, error) {
		held, err := r.replicaSet.AbandonTransaction(ctx, r.database, counterCollection, bson.D{{Key: "_id",
			Value: counterID}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "value", Value: int64(1)}}}})

		return fmt.Sprintf("the counter was held for %v", held.Round(time.Millisecond)), err
	}},
}

// The document of the counter of the revisions of the Pods in the database of the MongoDB driver: see
// pkg/apiserver/storage/mongodb/driver.go.
const (
	counterCollection = "pods_meta"
	counterID         = "revision"
)

// injectFaults injects the failures of rounds rounds, with traffic before each one. After each failure, it waits
// until the replica set has a primary and two secondaries.
func (r *run) injectFaults(ctx context.Context, rounds int) {
	GinkgoHelper()

	for round := range rounds {
		for _, f := range faults {
			sleep(ctx, faultGap)

			at := r.now()
			detail, err := f.inject(ctx, r)
			Expect(err).NotTo(HaveOccurred(), "failed to %s", f.name)

			healthCtx, cancel := context.WithTimeout(ctx, healthTimeout)
			err = r.replicaSet.WaitHealthy(healthCtx)

			cancel()
			Expect(err).NotTo(HaveOccurred(), "after %s", f.name)

			r.mu.Lock()
			r.faults = append(r.faults, fmt.Sprintf("round %d at %v: %s (%s), healthy after %v", round+1,
				at.Round(time.Millisecond), f.name, detail, (r.now()-at).Round(time.Millisecond)))
			r.mu.Unlock()
		}
	}

	sleep(ctx, faultGap)
}

// catchUp waits until each watch has the last commit, and returns its revision. A write that the end of the traffic
// stopped can still commit, so catchUp waits a second first.
func (r *run) catchUp(ctx context.Context) int64 {
	GinkgoHelper()

	sleep(ctx, time.Second)

	var final int64

	Eventually(func() error {
		var err error

		final, err = r.reference.Revision(ctx)

		return err
	}).WithTimeout(time.Minute).Should(Succeed())

	Eventually(func() map[string]int64 {
		behind := map[string]int64{}

		for name, last := range r.last {
			if revision := last.Load(); revision < final {
				behind[name] = revision
			}
		}

		return behind
	}).WithTimeout(catchUpTimeout).WithPolling(retryDelay).Should(BeEmpty(),
		"the watches that do not have the revision %d", final)

	return final
}

// history returns the history of the run up to the revision final. The commits are the events of the reference watch.
func (r *run) history(final int64) *history {
	r.mu.Lock()
	defer r.mu.Unlock()

	h := &history{start: r.start, initial: r.initial, ops: r.ops, watches: map[string][]session{},
		resumable: map[string]bool{}}

	// A watch of the store resumes at its last revision, so it never lists again.
	for _, s := range r.servers {
		h.resumable[s.name+"/store"] = true
	}

	for _, s := range r.watches[referenceWatch] {
		for _, c := range s.events {
			if c.revision <= final {
				h.commits = append(h.commits, c)
			}
		}
	}

	for name, sessions := range r.watches {
		for _, s := range sessions {
			if s.start > final {
				continue
			}

			s.events = slices.DeleteFunc(slices.Clone(s.events), func(c commit) bool { return c.revision > final })
			h.watches[name] = append(h.watches[name], s)
		}
	}

	return h
}

// summary describes a run: the failures, the commits, the check of porcupine, the consistency checks of the caches,
// the outcomes of the operations, and the sessions of the watches.
func (r *run) summary(h *history, l linearization) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var b strings.Builder

	fmt.Fprintf(&b, "%d apiservers, revisions %d to %d: %d commits in %v\n", len(r.servers), h.start, h.last(),
		len(h.commits), r.now().Round(time.Second))

	for _, f := range r.faults {
		fmt.Fprintf(&b, "  failure: %s\n", f)
	}

	fmt.Fprintf(&b, "  porcupine: %s\n", l)
	fmt.Fprintf(&b, "  consistency checks of the caches: %d success, %d error\n", r.checks["success"],
		r.checks["error"])

	counts, causes := map[string]int{}, map[string]int{}

	for _, o := range h.ops {
		name := o.kind.String()
		if !o.kind.isWrite() {
			name = o.path
		}

		name += " " + [...]string{"done", "refused", "unknown"}[o.outcome]
		counts[name]++

		if cause := digits.ReplaceAllString(o.err, "N"); cause != "" {
			causes[name+": "+cause[:min(len(cause), causeLength)]]++
		}
	}

	for _, name := range slices.Sorted(maps.Keys(counts)) {
		fmt.Fprintf(&b, "  %s: %d\n", name, counts[name])
	}

	for _, cause := range slices.Sorted(maps.Keys(causes)) {
		fmt.Fprintf(&b, "  cause: %d x %s\n", causes[cause], cause)
	}

	for _, name := range slices.Sorted(maps.Keys(h.watches)) {
		sessions, relisted, events, skipped := h.watches[name], 0, 0, int64(0)

		for i, s := range sessions {
			events += len(s.events)
			if s.relisted && i > 0 {
				relisted++
				skipped += s.start - sessions[i-1].last()
			}
		}

		fmt.Fprintf(&b, "  watch %s: %d sessions, %d after a list, %d events, %d commits skipped behind the lists\n",
			name, len(sessions), relisted, events, skipped)
	}

	return b.String()
}

// commitOfEvent returns the commit of an event of the driver.
func commitOfEvent(e mvcc.Event) (commit, error) {
	obj, err := runtime.Decode(codec, e.Value)
	if err != nil {
		return commit{}, fmt.Errorf("failed to decode the value of the revision %d: %w", e.Revision, err)
	}

	pod, ok := obj.(*example.Pod)
	if !ok {
		return commit{}, fmt.Errorf("the value of the revision %d is not a Pod: %T", e.Revision, obj)
	}

	return newCommit(e.Type, e.Revision, e.Key, pod), nil
}

// commitOfObject returns the commit of an event of a watch of the storage layer. The object of a DELETED event has
// the last value, with the revision of the delete. The watch cache wraps each object of an event in an object that
// keeps its encodings.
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
	c := commit{revision: revision, kind: eventType, key: key, token: pod.Labels[tokenLabel]}
	if eventType == watch.Modified {
		c.prev = pod.Labels[prevLabel]
	}

	return c
}

// newPod returns the Pod of key with a token.
func newPod(key, token string) *example.Pod {
	return &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: path.Base(key),
		Labels: map[string]string{tokenLabel: token}}}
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
		items[keyOf(&pods[i])] = itemState{revision: revisionOf(pods[i].ResourceVersion),
			token: pods[i].Labels[tokenLabel]}
	}

	return items
}

// revisionOf returns the revision of a resourceVersion, or -1 when it is not a number. A revision of -1 fails the
// checks.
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

// sleep waits for d, or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
