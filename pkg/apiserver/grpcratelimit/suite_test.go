package grpcratelimit

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestGRPCRateLimit runs the specs of the interceptors of the rate limits, each alone, with a fake clock. The specs of
// cmd/apiserver/app run the full chain of a whole apiserver.
func TestGRPCRateLimit(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server gRPC Rate Limit Suite")
}
