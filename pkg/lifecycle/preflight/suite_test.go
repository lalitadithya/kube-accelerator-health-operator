package preflight

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/klog/v2"
)

// TestPreflight runs the specs of the handler of the preflight webhook.
func TestPreflight(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Preflight Webhook Suite")
}

var _ = BeforeSuite(func() {
	klog.SetLogger(GinkgoLogr)
})
