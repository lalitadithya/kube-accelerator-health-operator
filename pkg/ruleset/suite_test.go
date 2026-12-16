package ruleset

// The specs of this package import Ginkgo by name, as g: the package declares Entry, which a dot import of Ginkgo
// would hide.

import (
	"fmt"
	"sync/atomic"
	"testing"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// The API server of the suite serves the CRDs of the chart. The rule sets of the stages are the rules of the
// QuarantinePolicies, the DrainPolicies and the RemediationPolicies, and the API server checks their shape, as Validate
// of the ruleset package of NVSentinel checks the TOML configuration at startup. Compile then checks the CEL of their
// rules.
func TestRuleSet(t *testing.T) {
	RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Rule Set Suite")
}

var env *testenv.Environment

var _ = g.BeforeSuite(func() {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = g.AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}
