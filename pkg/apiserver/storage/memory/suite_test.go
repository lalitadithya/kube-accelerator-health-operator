package memory

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// suite is the *testing.T of the suite. The conformance tests of k8s.io/apiserver need a *testing.T, so each spec runs
// its test as a subtest of it.
var suite *testing.T

// TestMemory runs the specs of the store in memory. They need no API server.
func TestMemory(t *testing.T) {
	suite = t

	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Memory Storage Suite")
}
