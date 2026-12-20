package app_test

import (
	"bytes"
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// jsonLines parses each whole line of output as a JSON object. A last line that the process still writes is left out.
func jsonLines(g Gomega, output []byte) []map[string]any {
	var lines []map[string]any

	for _, raw := range bytes.SplitAfter(output, []byte("\n")) {
		if !bytes.HasSuffix(raw, []byte("\n")) {
			continue
		}

		line := map[string]any{}
		g.Expect(json.Unmarshal(raw, &line)).To(Succeed(), "the line %q", raw)

		lines = append(lines, line)
	}

	return lines
}

// The JSON logs of the controller-manager, as the chart writes them.
var _ = Describe("The logs of the controller-manager", func() {
	It("are JSON lines with the version, and the module of each controller, with --logging-format=json",
		func(ctx SpecContext) {
			r := startReplica("--controllers=ttl", "--leader-elect=false", "--logging-format=json", "--v=2")
			expectDeletedByTTL(ctx, "logs-gone-node")

			Eventually(func(g Gomega) {
				lines := jsonLines(g, r.session.Err.Contents())

				g.Expect(lines).To(HaveEach(HaveKeyWithValue("version", testVersion)))
				g.Expect(lines).To(ContainElement(And(HaveKeyWithValue("msg", "Starting controller-manager"),
					HaveKeyWithValue("module", "controller-manager"), HaveKeyWithValue("commit", testCommit))))
				g.Expect(lines).To(ContainElement(And(HaveKeyWithValue("msg", "Deleted the Incident"),
					HaveKeyWithValue("module", "ttl"), HaveKeyWithValue("controller", "incident-ttl"),
					HaveKey("reconcileID"))))
			}).Should(Succeed())
		})
})
