package logfields

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestLogFields runs the specs of the package, which apply the logging configuration of the process.
func TestLogFields(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Log Fields Suite")
}
