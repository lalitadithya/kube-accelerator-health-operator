package server

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestAPIServer runs the specs of the scheme of the apiserver. The server
// itself runs in the specs of cmd/apiserver/app, against the API server of
// envtest.
func TestAPIServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Scheme Suite")
}
