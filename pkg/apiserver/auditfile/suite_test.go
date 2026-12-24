package auditfile

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestAuditFile runs the specs of the audit files on a folder of the test.
func TestAuditFile(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Audit File Suite")
}
