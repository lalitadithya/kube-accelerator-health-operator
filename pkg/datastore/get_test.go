package datastore

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the reads of the Kubernetes store, with a cache that lags the writes.

// startCache returns a cache of the API server that runs until stop, or until the spec ends.
func startCache() (c cache.Cache, stop func()) {
	GinkgoHelper()

	c, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	cacheCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- c.Start(cacheCtx)
	}()

	stop = func() {
		cancel()
		Eventually(done).Should(Receive(Not(HaveOccurred())))
	}
	DeferCleanup(cancel)

	return c, stop
}

// cachedVersion returns the resourceVersion of the Incident named name in c, or "" when c does not have it.
func cachedVersion(ctx context.Context, g Gomega, c cache.Cache, name string) string {
	incident := &v1alpha1.Incident{}

	err := c.Get(ctx, client.ObjectKey{Name: name}, incident)
	if client.IgnoreNotFound(err) != nil {
		g.Expect(err).NotTo(HaveOccurred())
	}

	return incident.ResourceVersion
}

// frozenCache returns a cache that has the Incident named name as the API server has it now, and then stops. A stopped
// cache still serves its objects, so it lags each later change, as a cache does before it gets the event.
func frozenCache(ctx context.Context, name string) cache.Cache {
	GinkgoHelper()

	frozen, stop := startCache()
	Eventually(func(g Gomega) {
		g.Expect(cachedVersion(ctx, g, frozen, name)).To(Equal(getIncident(ctx, name).ResourceVersion))
	}).Should(Succeed())
	stop()

	return frozen
}

// quarantined returns the condition Quarantined of a quarantine that holds.
func quarantined(incident *v1alpha1.Incident) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded, "Quarantined")
}

var _ = Describe("The reads of the Kubernetes store", func() {
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/nodestore_test.go: TestView_CacheLagsOwnWrite_ShowsTheWrite
	// The write of another controller can queue a pass before the cache has the write of the stage. Without the reply,
	// the quarantine stage then sees no record, takes its own cordon for a cordon of someone else, and never lifts it.
	It("returns the reply of the last write of its stage while the cache holds an older version", func(ctx context.Context) {
		createIncident(ctx, "read-lag")
		store := NewKubernetesStore(frozenCache(ctx, "read-lag"), env.Client)

		read, err := store.Get(ctx, "read-lag")
		Expect(err).NotTo(HaveOccurred())
		Expect(read.Status.Quarantine).To(BeNil())
		Expect(store.RecordQuarantine(ctx, read, &v1alpha1.QuarantineStatus{Cordoned: true}, quarantined(read))).
			To(Succeed())

		read, err = store.Get(ctx, "read-lag")
		Expect(err).NotTo(HaveOccurred())
		Expect(read.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
		Expect(read.ResourceVersion).To(Equal(getIncident(ctx, "read-lag").ResourceVersion))
	})

	It("reads the cache when the cache has a later write of another writer", func(ctx context.Context) {
		createIncident(ctx, "read-later")
		running, _ := startCache()
		store := NewKubernetesStore(running, env.Client)

		read := getIncident(ctx, "read-later")
		Expect(store.RecordQuarantine(ctx, read, &v1alpha1.QuarantineStatus{Cordoned: true}, quarantined(read))).
			To(Succeed())

		drained := getIncident(ctx, "read-later")
		Expect(NewKubernetesStore(nil, env.Client).RecordDrain(ctx, drained, &v1alpha1.DrainStatus{RuleSet: "drain/all"},
			v1alpha1.StageCondition(drained, v1alpha1.ConditionDrained, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining"))).To(Succeed())

		Eventually(func(g Gomega) {
			read, err := store.Get(ctx, "read-later")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(read.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{Cordoned: true}))
			g.Expect(read.Status.Drain).To(Equal(&v1alpha1.DrainStatus{RuleSet: "drain/all"}))
		}).Should(Succeed())
	})

	It("reads the cache for a new Incident with the name of its last write, and returns no Incident for one that is gone",
		func(ctx context.Context) {
			createIncident(ctx, "read-replaced")
			running, _ := startCache()
			store := NewKubernetesStore(running, env.Client)

			earlier := getIncident(ctx, "read-replaced")
			Expect(store.RecordQuarantine(ctx, earlier, &v1alpha1.QuarantineStatus{Cordoned: true},
				quarantined(earlier))).To(Succeed())

			Expect(env.Client.Delete(ctx, earlier)).To(Succeed())
			Eventually(func(g Gomega) {
				read, err := store.Get(ctx, "read-replaced")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(read).To(BeNil())
			}).Should(Succeed())

			Expect(store.RecordQuarantine(ctx, createIncident(ctx, "read-replaced"), &v1alpha1.QuarantineStatus{},
				quarantined(earlier))).To(Succeed())
			replacement := getIncident(ctx, "read-replaced")
			Expect(env.Client.Delete(ctx, replacement)).To(Succeed())
			again := createIncident(ctx, "read-replaced")

			Eventually(func(g Gomega) {
				read, err := store.Get(ctx, "read-replaced")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(read).NotTo(BeNil())
				g.Expect(read.UID).To(Equal(again.UID))
				g.Expect(read.Status.Quarantine).To(BeNil())
			}).Should(Succeed())
		})
})
