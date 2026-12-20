package memlimit

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestMemLimit runs the specs of the soft memory limit. They need no API server.
func TestMemLimit(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Memory Limit Suite")
}
