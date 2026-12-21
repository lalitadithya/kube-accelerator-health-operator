package stage

import (
	"context"
	"os"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/authentication/user"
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
	var apiserverClient, writer client.Client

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

		writer, err = client.New(asAPIServer(config), client.Options{Scheme: kubeclient.NewScheme(true)})
		Expect(err).NotTo(HaveOccurred())
	})

	It("reads an Incident, and records the sections of two stages", func(ctx SpecContext) {
		created := newIncident("apiserver-records")
		Expect(writer.Create(ctx, created)).To(Succeed())

		incident := &v1alpha1.Incident{}
		Eventually(func(g Gomega) {
			g.Expect(apiserverClient.Get(ctx, client.ObjectKey{Name: created.Name}, incident)).To(Succeed())
		}).Should(Succeed())

		_, err := Record(ctx, apiserverClient, incident, quarantineStage,
			&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
			quarantined(incident))
		Expect(err).NotTo(HaveOccurred())

		_, err = Record(ctx, apiserverClient, incident, drainStage,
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
	})
})

// asAPIServer returns config as the loopback user of the apiserver, the one writer that creates an Incident.
func asAPIServer(config *rest.Config) *rest.Config {
	loopback := rest.CopyConfig(config)
	loopback.Impersonate = rest.ImpersonationConfig{UserName: user.APIServerUser,
		Groups: []string{user.SystemPrivilegedGroup}}

	return loopback
}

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
