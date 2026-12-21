package stage

import (
	"context"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// startedCache returns a cache of the API server, with the field indexes of the manager when indexed, after its sync.
func startedCache(ctx context.Context, indexed bool) ctrlcache.Cache {
	GinkgoHelper()

	informers, err := ctrlcache.New(env.Config, ctrlcache.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	if indexed {
		Expect(cache.Setup(ctx, informers, nil)).To(Succeed())
	}

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer GinkgoRecover()
		defer close(done)

		Expect(informers.Start(cacheCtx)).To(Succeed())
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(BeClosed())
	})

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

	return informers
}

// newQueue returns a work queue of reconcile requests, which stops at the end of the spec.
func newQueue() workqueue.TypedRateLimitingInterface[reconcile.Request] {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	DeferCleanup(q.ShutDown)

	return q
}

// requestOf returns the reconcile request of the Incident named name.
func requestOf(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: client.ObjectKey{Name: name}}
}

// cached waits until reader has the Incident named name.
func cached(ctx context.Context, reader client.Reader, name string) {
	GinkgoHelper()

	Eventually(func() error {
		return reader.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{})
	}).WithContext(ctx).Should(Succeed())
}

var _ = Describe("The Incidents of a node", func() {
	It("are the Incidents whose nodeMeta names the node, from the index of the cache", func(ctx SpecContext) {
		reader := startedCache(ctx, true)
		incident := createIncident(ctx, "indexed-"+utilrand.String(6))
		other := createIncident(ctx, "indexed-"+utilrand.String(6))

		unindexed := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: "unindexed-" + utilrand.String(6)}}
		Expect(env.Client.Create(ctx, unindexed)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, unindexed))).To(Succeed())
		})

		for _, name := range []string{incident.Name, other.Name, unindexed.Name} {
			cached(ctx, reader, name)
		}

		Expect(IncidentRequests(ctx, reader, incident.Name)).To(ConsistOf(requestOf(incident.Name)))
		Expect(IncidentRequests(ctx, reader, other.Name)).To(ConsistOf(requestOf(other.Name)))
		Expect(IncidentRequests(ctx, reader, unindexed.Name)).To(BeEmpty(), "an Incident with no nodeMeta")
		Expect(IncidentRequests(ctx, reader, "node-with-no-incident")).To(BeEmpty())
	})

	It("go to the queue, one request for each Incident of the node", func(ctx SpecContext) {
		reader := startedCache(ctx, true)
		incident := createIncident(ctx, "queued-"+utilrand.String(6))
		cached(ctx, reader, incident.Name)

		q := newQueue()
		QueueIncidents(ctx, reader, incident.Name, q)
		QueueIncidents(ctx, reader, "node-with-no-incident", q)

		Expect(q.Len()).To(Equal(1))

		request, _ := q.Get()
		Expect(request).To(Equal(requestOf(incident.Name)))
	})

	It("go to the queue for a Node that the watch adds after the start, and not for a Node of the initial list",
		func(ctx SpecContext) {
			reader := startedCache(ctx, true)
			incident := createIncident(ctx, "new-node-"+utilrand.String(6))
			cached(ctx, reader, incident.Name)

			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: incident.Name}}
			q := newQueue()
			queueNewNode := QueueNewNode(reader)

			queueNewNode(ctx, event.CreateEvent{Object: node, IsInInitialList: true}, q)
			Expect(q.Len()).To(BeZero())

			queueNewNode(ctx, event.CreateEvent{Object: node}, q)
			Expect(q.Len()).To(Equal(1))

			request, _ := q.Get()
			Expect(request).To(Equal(requestOf(incident.Name)))
		})

	It("are none when the list fails, such as on a cache with no index of the nodeMeta", func(ctx SpecContext) {
		reader := startedCache(ctx, false)
		incident := createIncident(ctx, "no-index-"+utilrand.String(6))
		cached(ctx, reader, incident.Name)

		var logged []string

		logCtx := klog.NewContext(ctx, funcr.New(func(_, args string) { logged = append(logged, args) },
			funcr.Options{}))
		Expect(IncidentRequests(logCtx, reader, incident.Name)).To(BeEmpty())
		Expect(logged).To(ContainElement(ContainSubstring("Failed to list the Incidents of a node")))

		q := newQueue()
		QueueIncidents(logCtx, reader, incident.Name, q)
		Expect(q.Len()).To(BeZero())
	})
})
