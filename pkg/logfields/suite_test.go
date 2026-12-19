package logfields

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestLogFields runs the specs of the package. They apply the logging configuration of the process, so the suite
// starts no API server.
func TestLogFields(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Log Fields Suite")
}
