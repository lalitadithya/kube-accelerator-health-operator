package datastore

import (
	"context"
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// The specs of the Kubernetes store with the Incidents of the apiserver. The store has a client and a cache with the
// scheme of --incidents-from-apiserver, so it reads and writes the Incidents of the apiserver. The apiserver runs in
// process with --serve-incidents, and keeps the Incidents in MongoDB. That is the replica set of MONGODB_URI, or a
// container that the specs start with docker. envtest has no aggregator, so the client connects to the apiserver
// directly.
var _ = Describe("The Kubernetes store with the Incidents of the apiserver", Ordered, func() {
	var (
		// apiserverClient reads and writes the Incidents of the apiserver.
		apiserverClient client.Client
		// apiserverCache holds the Incidents of the apiserver. It runs until the end of the specs.
		apiserverCache cache.Cache
	)

	BeforeAll(func(ctx SpecContext) {
		certDir := GinkgoT().TempDir()

		kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
		Expect(err).NotTo(HaveOccurred())

		replicaSet, err := mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)

		server, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir,
			apiservertesting.Options{MongoDB: replicaSet}, "--serve-incidents")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Stop)

		config, err := server.AdminConfig(ctx, env, "datastore-admin")
		Expect(err).NotTo(HaveOccurred())

		apiserverClient, apiserverCache = incidentsClientAndCache(config)
	})

	// incident creates the Incident of the node in the apiserver, and returns it when the cache has it.
	incident := func(ctx context.Context, name string) *v1alpha1.Incident {
		GinkgoHelper()

		created := &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{
				Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "XID 48",
			}}},
		}
		Expect(apiserverClient.Create(ctx, created)).To(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(apiserverCache.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{})).To(Succeed())
		}).Should(Succeed())

		return created
	}

	It("reads an Incident, records the sections of two stages, and sets the finalizer of the quarantine",
		func(ctx SpecContext) {
			incident(ctx, "apiserver-records")
			s := NewKubernetesStore(apiserverCache, apiserverClient)

			read, err := s.Get(ctx, "apiserver-records")
			Expect(err).NotTo(HaveOccurred())
			Expect(read).NotTo(BeNil())

			Expect(s.RecordQuarantine(ctx, read, &v1alpha1.QuarantineStatus{Cordoned: true}, quarantined(read))).
				To(Succeed())
			Expect(s.RecordDrain(ctx, read, &v1alpha1.DrainStatus{RuleSet: "drain/all"},
				v1alpha1.StageCondition(read, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, "Draining"))).To(Succeed())
			Expect(s.SetQuarantineFinalizer(ctx, read, true)).To(Succeed())

			stored := &v1alpha1.Incident{}
			Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: "apiserver-records"}, stored)).To(Succeed())
			Expect(stored.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionQuarantined)).NotTo(BeNil())
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionDrained)).NotTo(BeNil())
			Expect(stored.Finalizers).To(ConsistOf(v1alpha1.QuarantineFinalizer))

			// The reply of the last write is the read of the store, also before the cache has the write.
			read, err = s.Get(ctx, "apiserver-records")
			Expect(err).NotTo(HaveOccurred())
			Expect(read.ResourceVersion).To(Equal(stored.ResourceVersion))

			Expect(s.SetQuarantineFinalizer(ctx, read, false)).To(Succeed())
			Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: "apiserver-records"}, stored)).To(Succeed())
			Expect(stored.Finalizers).To(BeEmpty())
		})

	It("sends a request from its source for an Incident of the apiserver, and for each change of it",
		func(ctx SpecContext) {
			created := incident(ctx, "apiserver-source")

			queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
			DeferCleanup(queue.ShutDown)
			Expect(NewKubernetesStore(apiserverCache, apiserverClient).Source().Start(ctx, queue)).To(Succeed())

			request := reconcile.Request{NamespacedName: client.ObjectKey{Name: "apiserver-source"}}
			Eventually(queue.Len).Should(BeNumerically(">", 0))
			Expect(nextRequests(queue)).To(ContainElement(request))

			patch := client.MergeFrom(created.DeepCopy())
			created.Labels = map[string]string{"example.com/pool": "training"}
			Expect(apiserverClient.Patch(ctx, created, patch)).To(Succeed())

			Eventually(queue.Len).Should(BeNumerically(">", 0))
			Expect(nextRequests(queue)).To(ConsistOf(request))
		})
})

// incidentsClientAndCache returns a client and a cache of the Incidents of the apiserver of config, with the scheme of
// --incidents-from-apiserver. The cache runs until the end of the specs of the container.
func incidentsClientAndCache(config *rest.Config) (client.Client, cache.Cache) {
	GinkgoHelper()

	scheme := kubeclient.NewScheme(true)

	c, err := client.New(config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	informers, err := cache.New(config, cache.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- informers.Start(ctx)
	}()

	DeferCleanup(func() {
		cancel()
		Eventually(done).Should(Receive(Not(HaveOccurred())))
	})

	return c, informers
}

// nextRequests returns the requests in queue, and marks them done.
func nextRequests(queue workqueue.TypedRateLimitingInterface[reconcile.Request]) []reconcile.Request {
	var requests []reconcile.Request

	for queue.Len() > 0 {
		request, _ := queue.Get()
		requests = append(requests, request)
		queue.Done(request)
	}

	return requests
}
