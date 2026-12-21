package validation

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestValidation runs the specs of the checks of a new IncidentReport and of a write of the spec of an Incident.
func TestValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Validation Suite")
}
