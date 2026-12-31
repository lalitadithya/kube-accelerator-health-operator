package pods

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestPods runs the specs of the package. They test pure functions, so the suite starts no API server.
func TestPods(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Pods Suite")
}
