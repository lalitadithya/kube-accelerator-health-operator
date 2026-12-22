package podutil

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestPodutil runs the specs of the package. They test pure functions, so the suite starts no API server.
func TestPodutil(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pod Utilities Suite")
}
