package postgresql

import (
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/postgresql/postgresqltest"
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
	It("stops the start for a missing name", func() {
		path := filepath.Join(GinkgoT().TempDir(), "statements.yaml")
		content := strings.Replace(chartStatements(), readRevisionLine, "", 1)
		Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

		_, err := LoadStatements(path)
		Expect(err).To(MatchError(ContainSubstring("the statement readRevision is missing")))
	})

	It("stops the open of a driver when PostgreSQL refuses to prepare a statement, and names the statement",
		func(ctx SpecContext) {
			refused := *statements
			refused.ReadRange = strings.Replace(refused.ReadRange, "mod_revision", "absent_column", 1)

			options := clientOptions(server.SSLMode, clientTimeout)
			options.Statements = &refused

			refusedClient, err := Connect(ctx, server.URI, options)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() { Expect(refusedClient.Close()).To(Succeed()) })

			_, err = tryOpenHistory(ctx, refusedClient, server.NewSchema(), clock.RealClock{})
			Expect(err).To(MatchError(And(
				ContainSubstring("failed to prepare the statement readRange"),
				ContainSubstring("absent_column"),
			)))
		})
})
