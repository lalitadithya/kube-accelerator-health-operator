package incidentevent

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestIncidentEvent runs the specs of the package on an API server with the CRDs of the chart.
func TestIncidentEvent(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Event Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(20 * time.Second)
	EnforceDefaultTimeoutsWhenUsingContexts()

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
