package convert

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestConvert runs the specs of the conversion of the incidents of the gRPC API to IncidentReports. The specs start no
// API server: the create of the apiserver runs on its storage.
func TestConvert(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Convert Suite")
}
