package app_test

import (
	"net/http"
	"os"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
)

// The start of the apiserver in the PostgreSQL mode, with a connection string that has a password.
var _ = Describe("The start of the apiserver in the PostgreSQL mode", func() {
	It("fails when PostgreSQL does not answer, with an error that names the file of the connection string and does "+
		"not show the password",
		func(ctx SpecContext) {
			uri := filepath.Join(GinkgoT().TempDir(), "postgresql-uri")
			connectionString := []byte("postgres://apiserver:Secret-Password-1@127.0.0.1:1/postgres\n")
			Expect(os.WriteFile(uri, connectionString, 0o600)).To(Succeed())

			_, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{},
				"--postgresql-uri-file="+uri,
				"--postgresql-schema=accelerator_health",
				"--postgresql-sslmode=disable",
				"--postgresql-timeout=1s",
			)
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to connect to PostgreSQL with the connection string in "+uri),
				Not(ContainSubstring("Secret-Password-1")),
			)))
		},
	)
})

// The apiserver in the PostgreSQL mode keeps the Incidents and the reports in the tables of its schema.
var _ = Describe("The apiserver in the PostgreSQL mode", Ordered, func() {
	var (
		testServer      *apiservertesting.TestServer
		postgreSQLAdmin *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		postgreSQL, err := postgresqltest.Start(ctx, postgresqltest.Options{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(postgreSQL.Stop)

		testServer, err = apiservertesting.StartTestServer(
			ctx,
			serverKubeconfig,
			certDir,
			apiservertesting.Options{PostgreSQL: postgreSQL},
		)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(testServer.Stop)

		postgreSQLAdmin, err = testServer.AdminConfig(ctx, env, "apiserver-postgresql-admin")
		Expect(err).NotTo(HaveOccurred())
	})

	It("passes the readiness check storage-incidents of the watch cache of the Incidents", func(ctx SpecContext) {
		probe := &rest.Config{
			Host:            testServer.URL,
			Timeout:         10 * time.Second,
			TLSClientConfig: rest.TLSClientConfig{CAData: testServer.CA},
		}

		readyz := func() string {
			_, body := tryGet(ctx, probe, "/readyz?verbose", "")

			return string(body)
		}

		Eventually(ctx, readyz).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(ContainSubstring("[+]storage-incidents ok"))
	})

	It("creates a report for a user with the writer role, and gets and lists it", func(ctx SpecContext) {
		writerConfig, err := testServer.WriterConfig(ctx, env, "apiserver-postgresql-writer")
		Expect(err).NotTo(HaveOccurred())

		code, created, err := createReport(ctx, writerConfig, newReport("node-postgresql"))
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusCreated))

		stored, err := getReport(ctx, postgreSQLAdmin, created.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(stored.Spec).To(BeComparableTo(created.Spec))

		list, err := listReports(postgreSQLAdmin, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(reportNames(list)).To(ConsistOf(created.Name))
	})

	It("creates an Incident, gets it, watches its change, and lists it from the watch cache", func(ctx SpecContext) {
		loopbackClient := apiServerClient(postgreSQLAdmin)
		incident := createIncident(ctx, loopbackClient, "postgresql")
		Expect(getIncident(ctx, loopbackClient, "postgresql")).To(HaveField("UID", incident.UID))

		watcher := watchFrom(ctx, loopbackClient, "postgresql", incident.ResourceVersion)
		quarantineStatus := &incidentv1alpha1.IncidentStatus{
			Quarantine: &incidentv1alpha1.QuarantineStatus{ObservedGeneration: 1},
		}
		applyStatus(ctx, loopbackClient, incident, "quarantine", quarantineStatus)

		event := nextEvent(watcher)
		Expect(event.Type).To(Equal(watch.Modified))
		Expect(event.Object).To(HaveField("Status.Quarantine", Equal(quarantineStatus.Quarantine)))

		cacheListOptions := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "0"}}
		cacheHasIncident := func(g Gomega) {
			cached := &incidentv1alpha1.IncidentList{}
			g.Expect(loopbackClient.List(ctx, cached, cacheListOptions)).To(Succeed())
			g.Expect(cached.Items).To(ContainElement(HaveField("ObjectMeta.Name", "postgresql")))
		}

		Eventually(ctx, cacheHasIncident).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(Succeed())
	})
})
