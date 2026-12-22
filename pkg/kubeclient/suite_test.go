package kubeclient

import (
	"fmt"
	"sync/atomic"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestKubeClient runs the specs of the package on the API server of envtest.
func TestKubeClient(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Kube Client Suite")
}

// env is the API server of the specs.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// nameCounter gives each object of the specs its own number.
var nameCounter atomic.Int64

// uniqueName returns a name for an object of one spec: the specs share the API server.
func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, nameCounter.Add(1))
}
