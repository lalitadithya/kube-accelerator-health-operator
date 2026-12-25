package postgresql

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql/postgresqltest"
)

// readRevisionLine is the line of the statement readRevision in the statements file of the chart.
const readRevisionLine = "  readRevision: SELECT revision FROM {meta}\n"

// chartStatements returns the content of the statements file of the chart.
func chartStatements() string {
	GinkgoHelper()

	statementsFile, err := postgresqltest.StatementsFile()
	Expect(err).NotTo(HaveOccurred())

	content, err := os.ReadFile(statementsFile)
	Expect(err).NotTo(HaveOccurred())
	Expect(string(content)).To(ContainSubstring(readRevisionLine))

	return string(content)
}

var _ = Describe("The statements file of the PostgreSQL mode", func() {
	DescribeTable("stops the start for a missing file, an unknown name or a missing name",
		func(content func() string, message string) {
			path := filepath.Join(GinkgoT().TempDir(), "statements.yaml")
			if content != nil {
				Expect(os.WriteFile(path, []byte(content()), 0o600)).To(Succeed())
			}

			_, err := LoadStatements(path)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("a missing file", nil, "no such file or directory"),
		Entry(
			"an unknown name",
			func() string {
				return strings.Replace(chartStatements(), readRevisionLine, readRevisionLine+"  readRevisions2: SELECT 1\n", 1)
			},
			`unknown field "spec.readRevisions2"`,
		),
		Entry(
			"a missing name",
			func() string { return strings.Replace(chartStatements(), readRevisionLine, "", 1) },
			"the statement readRevision is missing",
		),
	)

	It("stops the open of a driver when PostgreSQL refuses to prepare a statement, and names the statement",
		func(ctx SpecContext) {
			refused := *statements
			refused.ReadRange = strings.Replace(refused.ReadRange, "mod_revision", "absent_column", 1)

			options := clientOptions(server.SSLMode, clientTimeout)
			options.Statements = &refused

			refusedClient, err := Connect(ctx, server.URI, options)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(refusedClient.Close()).To(Succeed()) })

			_, err = Open(ctx, refusedClient, server.NewSchema(), "pods", groupOptions(refusedClient))
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to prepare the statement readRange"),
				ContainSubstring("absent_column"),
			)))
		})
})
