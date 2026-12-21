package grpcvalidation

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestGRPCValidation runs the specs of the validation interceptor.
func TestGRPCValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server gRPC Validation Suite")
}
