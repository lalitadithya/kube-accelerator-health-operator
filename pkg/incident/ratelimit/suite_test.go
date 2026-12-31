package ratelimit

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestRateLimit runs the specs of the interceptors of the rate limits.
func TestRateLimit(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident gRPC Rate Limit Suite")
}
