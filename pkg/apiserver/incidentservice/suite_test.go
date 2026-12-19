package incidentservice

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestIncidentService runs the specs of the incident service in the CRD mode: the service writes the Incidents and
// the IncidentReports as custom resources, with a client of the API server of envtest. The specs of the MongoDB mode
// are in cmd/apiserver/app: there the service writes with the loopback client of a whole apiserver.
func TestIncidentService(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Service Suite")
}

// env is the API server of the suite. The service writes the custom resources with a client of the API server, with
// no cache.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	// The specs read the metrics of the service.
	RegisterMetrics()
})
