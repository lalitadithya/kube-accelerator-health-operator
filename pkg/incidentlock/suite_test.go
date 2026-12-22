package incidentlock

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestIncidentLock runs the specs of the package.
func TestIncidentLock(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Lock Suite")
}
