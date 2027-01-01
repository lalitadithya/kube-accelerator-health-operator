package app_test

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
)

// tryStartServer returns the error of a start that must fail; a server that starts anyway stops with no klog exit.
func tryStartServer(ctx context.Context, options apiservertesting.Options, flags ...string) error {
	GinkgoHelper()

	interceptExit()

	testServer, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, options, flags...)
	if err == nil {
		DeferCleanup(testServer.Stop)
	}

	return err
}

// The start of the apiserver, which stops on a ValidationTest that a revalidation cannot run.
var _ = Describe("The start of the apiserver with the ValidationTests", func() {
	It("fails for a revalidation rule that names a ValidationTest of no file, with an error that names the rule and "+
		"the test",
		func(ctx SpecContext) {
			policy := "start-" + utilrand.String(5)
			createRevalidationPolicy(ctx, policy, "dcgm-diag")

			err := tryStartServer(
				ctx,
				apiservertesting.Options{Full: true},
				"--validation-test-dirs="+testFolder(fmt.Sprintf(loopbackTestFile, "loopback")),
			)
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to load the rules and the tests"),
				ContainSubstring("failed to check the tests of the PipelinePolicies"),
				ContainSubstring("the revalidation of rule revalidate-nodes names the ValidationTest dcgm-diag, which no "+
					"test file has"),
			)))
		})
})

// The flags of the MongoDB mode and of the PostgreSQL mode, as in the chart.
const (
	// mongoDBURIFile is the flag of the file of the connection string of MongoDB.
	mongoDBURIFile = "--mongodb-uri-file=/var/run/apiserver/mongodb/uri"
	// mongoDBDatabase is the flag of the database of MongoDB.
	mongoDBDatabase = "--mongodb-database=accelerator-health"
	// postgreSQLURIFile is the flag of the file of the connection string of PostgreSQL.
	postgreSQLURIFile = "--postgresql-uri-file=/var/run/apiserver/postgresql/uri"
	// postgreSQLSchema is the flag of the schema of PostgreSQL.
	postgreSQLSchema = "--postgresql-schema=accelerator_health"
	// postgreSQLStatementsFile is the flag of the statements file of PostgreSQL.
	postgreSQLStatementsFile = "--postgresql-statements-file=/etc/accelerator-health/postgresql/statements.yaml"
)

// The start of the apiserver, which checks the flags before it creates any server.
var _ = Describe("The start of the apiserver with flags that do not go together", func() {
	DescribeTable("fails, with an error that names each flag",
		func(ctx SpecContext, flags []string, messages []string) {
			err := tryStartServer(ctx, apiservertesting.Options{}, flags...)
			Expect(err).To(HaveOccurred())

			for _, message := range messages {
				Expect(err).To(MatchError(ContainSubstring(message)))
			}
		},
		Entry(
			"a flag of MongoDB with no file of the connection string",
			[]string{mongoDBDatabase},
			[]string{"--mongodb-database needs --mongodb-uri-file"},
		),
		Entry(
			"--history-enabled with the Incidents in the database and the history as custom resources",
			[]string{mongoDBURIFile, mongoDBDatabase, "--incidents-storage=database", "--history-enabled"},
			[]string{"--history-enabled with --incidents-storage=database needs --history-storage=database"},
		),
		Entry(
			"a file of the connection string with no resource in the database",
			[]string{mongoDBURIFile, mongoDBDatabase, "--incidents-storage=crd", "--history-enabled"},
			[]string{
				"--mongodb-uri-file and --postgresql-uri-file need --incidents-storage=database or " +
					"--history-storage=database",
			},
		),
		Entry(
			"a resource in the database with no file of a connection string",
			[]string{"--incidents-storage=database", "--history-storage=database"},
			[]string{
				"--incidents-storage=database needs --mongodb-uri-file",
				"--history-storage=database needs --mongodb-uri-file or --postgresql-uri-file",
			},
		),
		Entry(
			"the Incidents in PostgreSQL",
			[]string{
				postgreSQLURIFile,
				postgreSQLStatementsFile,
				postgreSQLSchema,
				"--postgresql-sslmode=verify-full",
				"--incidents-storage=database",
				"--history-storage=database",
			},
			[]string{
				"--incidents-storage=database needs --mongodb-uri-file: PostgreSQL keeps only the IncidentReports of " +
					"--history-storage=database",
			},
		),
		Entry(
			"the MongoDB mode with no database",
			[]string{mongoDBURIFile},
			[]string{"--mongodb-database is necessary with --mongodb-uri-file"},
		),
		Entry(
			"a client certificate of MongoDB with no key",
			[]string{mongoDBURIFile, mongoDBDatabase, "--mongodb-cert-file=/tls.crt"},
			[]string{"--mongodb-cert-file needs --mongodb-key-file"},
		),
		Entry(
			"an address of Valkey with no password file, in the MongoDB mode",
			[]string{mongoDBURIFile, mongoDBDatabase, "--valkey-address=valkey:6379"},
			[]string{"--valkey-address needs --valkey-password-file"},
		),
		Entry(
			"a flag of Valkey with no MongoDB",
			[]string{"--valkey-address=valkey:6379", "--valkey-password-file=/var/run/apiserver/valkey/password"},
			[]string{"--valkey-address, --valkey-password-file and --valkey-ca-file need --mongodb-uri-file"},
		),
		Entry(
			"the MongoDB mode and the PostgreSQL mode together",
			[]string{
				mongoDBURIFile,
				mongoDBDatabase,
				postgreSQLURIFile,
				postgreSQLStatementsFile,
				postgreSQLSchema,
				"--postgresql-sslmode=verify-full",
			},
			[]string{"--mongodb-uri-file and --postgresql-uri-file exclude each other"},
		),
		Entry(
			"the PostgreSQL mode with no schema, sslmode or statements file",
			[]string{postgreSQLURIFile},
			[]string{
				"--postgresql-schema is necessary with --postgresql-uri-file",
				"--postgresql-sslmode is necessary with --postgresql-uri-file",
				"--postgresql-statements-file is necessary with --postgresql-uri-file",
			},
		),
		Entry(
			"a client certificate of PostgreSQL with no key, and TLS files with the sslmode disable",
			[]string{
				postgreSQLURIFile,
				postgreSQLStatementsFile,
				postgreSQLSchema,
				"--postgresql-sslmode=disable",
				"--postgresql-cert-file=/tls.crt",
			},
			[]string{
				"--postgresql-cert-file needs --postgresql-key-file",
				"--postgresql-ca-file, --postgresql-cert-file and --postgresql-key-file need an sslmode with TLS",
			},
		),
	)
})

// createRevalidationPolicy creates a PipelinePolicy whose rule revalidate-nodes revalidates with test, for the spec.
func createRevalidationPolicy(ctx context.Context, name, test string) {
	GinkgoHelper()

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "revalidate-nodes",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{
					Enabled: true,
					Tests:   []incidentv1alpha1.ValidationTestReference{{Name: test}},
				},
			}},
		},
	}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})
}
