package app_test

import (
	"net/http"
	"os"
	"path/filepath"

	"github.com/lib/pq"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"

	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
)

// The start of the apiserver in the PostgreSQL mode, with a connection string that has a password.
var _ = Describe("The start of the apiserver in the PostgreSQL mode", func() {
	var (
		uri            string
		statementsFile string
	)

	BeforeEach(func() {
		uri = filepath.Join(GinkgoT().TempDir(), "postgresql-uri")
		connectionString := []byte("postgres://apiserver:Secret-Password-1@127.0.0.1:1/postgres\n")
		Expect(os.WriteFile(uri, connectionString, 0o600)).To(Succeed())

		var err error

		statementsFile, err = postgresqltest.StatementsFile()
		Expect(err).NotTo(HaveOccurred())
	})

	It("fails when PostgreSQL does not answer, with an error that names the file of the connection string and does "+
		"not show the password",
		func(ctx SpecContext) {
			_, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{},
				"--postgresql-uri-file="+uri,
				"--postgresql-schema=accelerator_health",
				"--postgresql-sslmode=disable",
				"--postgresql-timeout=1s",
				"--postgresql-start-timeout=0s",
				"--postgresql-statements-file="+statementsFile,
			)
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to connect to PostgreSQL with the connection string in "+uri),
				Not(ContainSubstring("Secret-Password-1")),
			)))
		},
	)

	It("fails before a connection when the statements file is missing", func(ctx SpecContext) {
		absent := filepath.Join(GinkgoT().TempDir(), "statements.yaml")

		_, err := apiservertesting.StartTestServer(
			ctx,
			serverKubeconfig,
			certDir,
			apiservertesting.Options{},
			"--postgresql-uri-file="+uri,
			"--postgresql-schema=accelerator_health",
			"--postgresql-sslmode=disable",
			"--postgresql-statements-file="+absent,
		)
		Expect(err).To(MatchError(And(
			ContainSubstring("failed to load the statements of PostgreSQL"),
			ContainSubstring(absent),
		)))
	})
})

// The apiserver in the PostgreSQL mode keeps the reports in the tables of its schema, and the Incidents stay CRDs.
var _ = Describe("The apiserver in the PostgreSQL mode", Ordered, func() {
	var (
		postgreSQL      *postgresqltest.Server
		schema          string
		testServer      *apiservertesting.TestServer
		postgreSQLAdmin *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		var err error

		postgreSQL, err = postgresqltest.Start(ctx, postgresqltest.Options{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(postgreSQL.Stop)

		schema = postgreSQL.NewSchema()

		testServer, err = apiservertesting.StartTestServer(
			ctx,
			serverKubeconfig,
			certDir,
			apiservertesting.Options{PostgreSQL: postgreSQL},
			"--postgresql-schema="+schema,
		)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(testServer.Stop)

		postgreSQLAdmin, err = testServer.AdminConfig(ctx, env, "apiserver-postgresql-admin")
		Expect(err).NotTo(HaveOccurred())
	})

	It("sends each report that a writer creates after a list to a watch from the resourceVersion of the list",
		func(ctx SpecContext) {
			writerConfig, err := testServer.WriterConfig(ctx, env, "apiserver-postgresql-watch-writer")
			Expect(err).NotTo(HaveOccurred())

			expectLaterReports(ctx, writerConfig, postgreSQLAdmin)
		},
	)

	It("ends a watch from a resourceVersion whose events the retention deleted with 410 Expired, and the reader lists "+
		"again and watches from the new resourceVersion",
		func(ctx SpecContext) {
			writerConfig, err := testServer.WriterConfig(ctx, env, "apiserver-postgresql-retention-writer")
			Expect(err).NotTo(HaveOccurred())

			list, err := listReports(postgreSQLAdmin, nil)
			Expect(err).NotTo(HaveOccurred())

			createReports(ctx, writerConfig, "node-retention-deleted")

			events := pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier("incidentreports_events")
			_, err = postgreSQL.Admin().ExecContext(ctx, "DELETE FROM "+events)
			Expect(err).NotTo(HaveOccurred())

			event := nextEvent(watchReports(ctx, postgreSQLAdmin, list.ResourceVersion))
			Expect(event.Type).To(Equal(watch.Error), "%v", event.Object)
			Expect(event.Object).To(And(
				HaveField("Code", BeEquivalentTo(http.StatusGone)),
				HaveField("Reason", metav1.StatusReasonExpired),
			))

			again, err := listReports(postgreSQLAdmin, nil)
			Expect(err).NotTo(HaveOccurred())

			watcher := watchReports(ctx, postgreSQLAdmin, again.ResourceVersion)
			created := createReports(ctx, writerConfig, "node-retention-later")
			Expect(addedReport(watcher).Name).To(Equal(created[0]))
		},
	)

})
