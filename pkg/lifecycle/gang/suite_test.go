package gang

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestGang runs the specs of the preflight controller.
func TestGang(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Gang Suite")
}

// env is the API server of the suite, which serves the native PodGroups.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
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
