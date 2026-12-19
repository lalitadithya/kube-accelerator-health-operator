package grpcauth

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestGRPCAuth runs the specs of the authentication of the incident gRPC API. The TokenReviews and the TokenRequests
// go to the API server of envtest, with real tokens of pods on nodes.
func TestGRPCAuth(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server gRPC Authentication Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)
})
