package service

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestIncidentService runs the specs of the incident service in the CRD mode.
func TestIncidentService(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Service Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 20 * time.Second
	// pollingInterval is the time between two tries of an Eventually, as the default of Gomega.
	pollingInterval = 10 * time.Millisecond
)

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)
})
