package grpcserver

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestGRPCServer runs the specs of the package. They call the interceptors of the server directly, so the suite starts
// no server.
func TestGRPCServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "gRPC Server Suite")
}
