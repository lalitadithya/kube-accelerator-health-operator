package gang

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestGang runs the specs of the gang controller.
func TestGang(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Gang Suite")
}
