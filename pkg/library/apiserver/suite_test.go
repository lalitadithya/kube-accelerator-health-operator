package apiserver

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestAPIServer runs the specs of the scheme of the library. The server
// itself runs in the specs of cmd/library/app, against the API server of
// envtest.
func TestAPIServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Library API Server Suite")
}
