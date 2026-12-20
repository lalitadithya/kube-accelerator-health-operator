package ruleset

import (
	"fmt"
	"sync/atomic"
	"testing"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestRuleSet runs the specs of the package on an API server with the CRDs of the chart.
func TestRuleSet(t *testing.T) {
	RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Rule Set Suite")
}

// env is the API server of the suite.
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

// nameCounter counts the names that uniqueName gives.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}
