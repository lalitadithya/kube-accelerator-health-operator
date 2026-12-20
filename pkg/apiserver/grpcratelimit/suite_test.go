package grpcratelimit

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestGRPCRateLimit runs the specs of the interceptors of the rate limits.
func TestGRPCRateLimit(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server gRPC Rate Limit Suite")
}
