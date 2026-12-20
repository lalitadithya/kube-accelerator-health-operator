package remediationrequests

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestRequests runs the specs of the RemediationRequests of the remediation stage.
func TestRequests(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Remediation Requests Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
