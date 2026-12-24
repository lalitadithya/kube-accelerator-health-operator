package breaker

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

// The quarantine controller covers the breaker; these specs keep the two cases that it cannot reach easily.
var _ = Describe("SlidingWindowBreaker", func() {
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes above the fleet size is clamped to it
	It("clamps a window bound above the number of nodes to the number of nodes", func() {
		breaker := &SlidingWindowBreaker{cfg: Config{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1000))}}

		threshold, err := breaker.tripThreshold(288)

		Expect(err).NotTo(HaveOccurred())
		Expect(threshold).To(Equal(288))
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute bound above the fleet size is NOT clamped
	It("does not clamp a standing bound above the number of nodes", func() {
		threshold, err := nodesOf(ptr.To(intstr.FromInt32(1000)), 288)

		Expect(err).NotTo(HaveOccurred())
		Expect(threshold).To(Equal(1000))
	})
})
