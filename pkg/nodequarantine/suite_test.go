package nodequarantine

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestNodeQuarantine(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Quarantine Suite")
}

var env *testenv.Environment

var _ = BeforeSuite(func() {
	// The API server of envtest is slower when the suites of other packages run at the same time.
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
