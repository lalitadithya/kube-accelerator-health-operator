package v1alpha1

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestV1alpha1 runs the specs of the version v1alpha1 of the API of the library: the hash that names a report.
func TestV1alpha1(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Library API v1alpha1 Suite")
}
