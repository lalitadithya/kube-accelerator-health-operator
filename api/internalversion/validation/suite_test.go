package validation

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestValidation runs the specs of the checks of a new IncidentReport. The checks read only the report, so the suite
// starts no API server.
func TestValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Validation Suite")
}
