package breaker

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The quarantine controller covers the breakers; these specs keep the two cases that it cannot reach easily.
var _ = Describe("A circuit breaker", func() {
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes above the fleet size is clamped to it
	It("clamps a window bound above the number of nodes to the number of nodes, and names the fleet size", func() {
		breaker := &slidingWindowBreaker{
			circuitBreaker: incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1000))},
		}

		threshold, bound, err := breaker.tripThreshold(288)

		Expect(err).NotTo(HaveOccurred())
		Expect(threshold).To(Equal(288))
		Expect(bound).To(Equal(boundFleetSize))
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute bound above the fleet size is NOT clamped
	It("does not clamp a standing bound above the number of nodes", func() {
		threshold, err := nodesOf(ptr.To(intstr.FromInt32(1000)), 288)

		Expect(err).NotTo(HaveOccurred())
		Expect(threshold).To(Equal(1000))
	})
})
