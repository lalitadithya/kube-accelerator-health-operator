package stage

import (
	"context"
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// The specs run the apiserver in process in the MongoDB mode, and use the scheme of --incidents-from-apiserver.
var _ = Describe("The records of the stages with the Incidents of the apiserver", Ordered, func() {
	var apiserverClient client.Client

	BeforeAll(func(ctx SpecContext) {
		certDir := GinkgoT().TempDir()

		kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
		Expect(err).NotTo(HaveOccurred())

		replicaSet, err := mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(replicaSet.Stop)

		server, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir,
			apiservertesting.Options{MongoDB: replicaSet})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Stop)

		config, err := server.AdminConfig(ctx, env, "stage-admin")
		Expect(err).NotTo(HaveOccurred())

		apiserverClient = incidentsClient(config)
	})

	It("reads an Incident, records the sections of two stages, and reads the reply of its last record",
		func(ctx SpecContext) {
			created := &v1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: "apiserver-records"},
				Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{{
					Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "XID 48",
				}}},
			}
			Expect(apiserverClient.Create(ctx, created)).To(Succeed())

			writes := NewLastWrites(keepAll)

			var incident *v1alpha1.Incident

			Eventually(func(g Gomega) {
				var err error
				incident, err = read(ctx, apiserverClient, writes, created.Name)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident).NotTo(BeNil())
			}).Should(Succeed())

			record(ctx, apiserverClient, writes, incident, &v1alpha1.QuarantineStatus{ObservedGeneration: 1})
			_, err := Record(ctx, apiserverClient, incident, drainStage,
				&v1alpha1.IncidentStatus{Drain: &v1alpha1.DrainStatus{ObservedGeneration: 1}},
				v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonInProgress, "Draining"))
			Expect(err).NotTo(HaveOccurred())

			stored := &v1alpha1.Incident{}
			Eventually(func(g Gomega) {
				g.Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: created.Name}, stored)).To(Succeed())
				g.Expect(stored.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: 1}))
			}).Should(Succeed())
			Expect(stored.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{ObservedGeneration: 1}))
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionQuarantined)).NotTo(BeNil())
			Expect(meta.FindStatusCondition(stored.Status.Conditions, v1alpha1.ConditionDrained)).NotTo(BeNil())

			incident, err = read(ctx, apiserverClient, writes, created.Name)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{ObservedGeneration: 1}))
		})
})

// incidentsClient returns a client of the Incidents of the apiserver of config, which reads them from a cache.
func incidentsClient(config *rest.Config) client.Client {
	GinkgoHelper()

	scheme := kubeclient.NewScheme(true)

	informers, err := cache.New(config, cache.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	c, err := client.New(config, client.Options{Scheme: scheme, Cache: &client.CacheOptions{Reader: informers}})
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

	return c
}
