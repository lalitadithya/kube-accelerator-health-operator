package nodecache

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestNodeCache runs the specs of the package. They test pure functions, so the suite starts no API server.
func TestNodeCache(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Cache Suite")
}
