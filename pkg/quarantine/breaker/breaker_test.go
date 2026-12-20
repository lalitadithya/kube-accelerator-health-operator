package breaker

import (
	"context"
	"fmt"
	"math"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("SlidingWindowBreaker", func() {
	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestDoesNotTripBelowThreshold
	It("does not trip below the threshold", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, time.Minute, "")

		for i := range 3 {
			b.AddCordonEvent(fmt.Sprintf("node%d", i))
		}

		expectClosed(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripsWhenAboveThreshold
	It("trips at the threshold", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, time.Minute, "")

		for i := range 5 {
			b.AddCordonEvent(fmt.Sprintf("node%d", i))
		}

		expectTripped(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestForceStateOverridesComputation
	It("takes a forced state over the computed one", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, time.Minute, "")
		Expect(currentState(b)).To(Equal(StateClosed), "the breaker starts CLOSED")

		Expect(b.forceState(ctx, StateTripped)).To(Succeed())
		expectTripped(ctx, b)

		Expect(b.forceState(ctx, StateClosed)).To(Succeed())
		expectClosed(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestWindowExpiryResetsCounts
	It("forgets the cordons when the window passes", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, 2*time.Second, "")

		for i := range 6 {
			b.AddCordonEvent(fmt.Sprintf("node%d", i))
		}

		expectTripped(ctx, b)

		Expect(b.forceState(ctx, StateClosed)).To(Succeed())

		time.Sleep(2100 * time.Millisecond)

		expectClosed(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestInitializeFromReadState
	It("starts in the state of its ConfigMap", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, time.Minute, StateTripped)

		Expect(currentState(b)).To(Equal(StateTripped))
		expectTripped(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestFlappingNodeDoesNotMultiplyCount
	It("counts a node that flaps once", func(ctx SpecContext) {
		b := newTestBreaker(ctx, 10, 50, time.Minute, "")

		for range 10 {
			b.AddCordonEvent("flapping-node")
		}

		expectClosed(ctx, b)

		for i := range 4 {
			b.AddCordonEvent(fmt.Sprintf("node%d", i))
		}

		expectTripped(ctx, b)
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestNewSlidingWindowBreaker_NoBoundsConfigured_ReturnsError
	It("is not created with no bound", func(ctx SpecContext) {
		b, err := NewSlidingWindowBreaker(ctx, Config{
			Window:             time.Second,
			K8sClient:          newClient(),
			ConfigMapName:      uniqueName("circuit-breaker"),
			ConfigMapNamespace: configMapNamespace,
		})

		Expect(err).To(MatchError(ContainSubstring(
			"requires percentage, maxNodes, maxCordonedNodes or maxCordonedPercentage")))
		Expect(b).To(BeNil())
	})

	DescribeTable("is not created with a window that is not positive",
		func(ctx SpecContext, window time.Duration) {
			b, err := NewSlidingWindowBreaker(ctx, Config{
				Window:               window,
				TripMaxCordonedNodes: 5,
				K8sClient:            newClient(),
				ConfigMapName:        uniqueName("circuit-breaker"),
				ConfigMapNamespace:   configMapNamespace,
			})

			Expect(err).To(MatchError(ContainSubstring("window must be a positive duration")))
			Expect(b).To(BeNil())
		},
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestNewSlidingWindowBreaker_RejectsNonPositiveWindow/zero window
		Entry("a zero window", time.Duration(0)),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestNewSlidingWindowBreaker_RejectsNonPositiveWindow/negative window
		Entry("a negative window", -5*time.Minute),
	)

	Describe("the standing bound", func() {
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundReached_Trips
		It("trips the breaker when it is reached", func(ctx SpecContext) {
			createNodes(ctx, 1)
			createQuarantinedIncidents(ctx, 2)
			createIncident(ctx, metav1.ConditionFalse, v1alpha1.ReasonPaused)

			b := newBreaker(ctx, Config{Window: time.Minute, TripMaxCordonedNodes: 3})

			expectTripped(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundNotReached_DoesNotTrip
		It("does not trip the breaker one below it", func(ctx SpecContext) {
			b := newStandingBoundBreaker(ctx, 5, 0, 4)
			createIncident(ctx, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
			createIncident(ctx, metav1.ConditionFalse, v1alpha1.ReasonSkipped)

			cordoned := createNode(ctx, uniqueName("cordoned-node"))
			Expect(cordonNode(ctx, cordoned)).To(Succeed())

			expectClosed(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingBoundDisabled_IgnoresCordonedCount
		It("does not act on the quarantines when it is zero", func(ctx SpecContext) {
			createNodes(ctx, 1)
			createQuarantinedIncidents(ctx, 3)

			b := newBreaker(ctx, Config{Window: time.Minute, TripMaxNodes: 1000})

			expectClosed(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_CordonedNodeLookupFails_ReturnsError
		It("reports a count of the quarantines that failed", func(ctx SpecContext) {
			createNodes(ctx, 1)

			b := newBreaker(ctx, Config{
				Window:               time.Minute,
				TripMaxCordonedNodes: 3,
				K8sClient:            NewClient(readerWithout(clientgoscheme.AddToScheme), env.Clientset),
			})

			_, err := b.IsTripped(ctx)
			Expect(err).To(MatchError(ContainSubstring("cordoned node count")))
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_WindowBoundReachedAndCordonedLookupFails_StillTrips
		It("does not keep the breaker from tripping on the window bound when the count fails", func(ctx SpecContext) {
			createNodes(ctx, 1)

			b := newBreaker(ctx, Config{
				Window:               time.Minute,
				TripMaxNodes:         1,
				TripMaxCordonedNodes: 10,
				K8sClient:            NewClient(readerWithout(clientgoscheme.AddToScheme), env.Clientset),
			})

			b.AddCordonEvent("some-cordoned-node")

			expectTripped(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingPercentageReached_Trips
		It("trips the breaker when its percentage is reached", func(ctx SpecContext) {
			b := newStandingBoundBreaker(ctx, 0, 100, 1)

			expectTripped(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_StandingPercentageNotReached_DoesNotTrip
		It("does not trip the breaker when no quarantine holds", func(ctx SpecContext) {
			b := newStandingBoundBreaker(ctx, 0, 100, 0)

			expectClosed(ctx, b)
		})
	})

	Describe("in a cluster with no node", func() {
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_NoGPUNodes_StaysClosed
		It("stays CLOSED", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, newClient())

			for range 2 {
				expectClosed(ctx, b)
			}
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_NoGPUNodesAfterCordonedNodeDeleted_StaysClosed
		It("stays CLOSED after a cordon of a node that is deleted", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, newClient())

			b.AddCordonEvent("last-node-replaced")

			expectClosed(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_NoGPUNodesCordonedLookupFails_ReturnsError
		It("reports a failure to read a node of a cordon, and stays CLOSED", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, NewClient(nodeListOnlyReader(), env.Clientset))

			b.AddCordonEvent("node-of-a-cordon")

			tripped, err := b.IsTripped(ctx)
			Expect(err).To(MatchError(ContainSubstring("node-of-a-cordon")))
			Expect(tripped).To(BeFalse())
			Expect(currentState(b)).To(Equal(StateClosed))
			Expect(storedState(ctx, b)).To(Equal(StateClosed))
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_GPUNodeJoinsAfterZero_UsesNodeCount
		It("counts a node that joins", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, newClient())
			expectClosed(ctx, b)

			createNodes(ctx, 1)
			Expect(b.getTotalNodes(ctx)).To(Equal(1))

			expectClosed(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_GPUNodesBackAfterCordonedNodeDeleted_StaysClosed
		PIt("does not count the cordon of a deleted node against the node that replaces it", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, newClient())

			b.AddCordonEvent("last-node-replaced")
			expectClosed(ctx, b)

			createNodes(ctx, 1)
			Expect(b.getTotalNodes(ctx)).To(Equal(1))

			expectClosed(ctx, b)
		})

		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestIsTripped_NodeCountError_ReturnsError
		It("reports a count of the nodes that failed, and stays CLOSED", func(ctx SpecContext) {
			b := newNoNodeBreaker(ctx, NewClient(readerWithout(v1alpha1.AddToScheme), env.Clientset))

			tripped, err := b.IsTripped(ctx)
			Expect(err).To(MatchError(ContainSubstring("failed to get total nodes")))
			Expect(tripped).To(BeFalse())
			Expect(currentState(b)).To(Equal(StateClosed))
			Expect(storedState(ctx, b)).To(Equal(StateClosed))
		})
	})

	DescribeTable("resolves the window bounds to the threshold of the fleet",
		func(percentage float64, maxNodes, totalNodes, wantThreshold int, wantBound Bound) {
			b := &SlidingWindowBreaker{cfg: Config{TripPercentage: percentage, TripMaxNodes: maxNodes}}

			threshold, bound := b.tripThreshold(totalNodes)

			Expect(threshold).To(Equal(wantThreshold), "threshold")
			Expect(bound).To(Equal(wantBound), "binding bound")
		},
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage only, unchanged from previous behaviour
		Entry("percentage only", 50.0, 0, 10, 5, boundPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up, so 1 percent of 288 is 3 not 2
		Entry("percentage rounds up, so 1 percent of 288 is 3 not 2", 1.0, 0, 288, 3, boundPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes only, independent of fleet size
		Entry("maxNodes only, independent of fleet size", 0.0, 5, 288, 5, boundMaxNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/both set, maxNodes is lower so it binds
		Entry("both set, maxNodes is lower so it binds", 50.0, 10, 288, 10, boundMaxNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/both set, percentage is lower so it binds
		Entry("both set, percentage is lower so it binds", 1.0, 100, 288, 3, boundPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/both set and equal, percentage binds
		Entry("both set and equal, percentage binds", 50.0, 5, 10, 5, boundPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/fleet growth cannot raise the effective limit past maxNodes
		Entry("fleet growth cannot raise the effective limit past maxNodes", 5.0, 10, 1000, 10, boundMaxNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold
		Entry("neither bound set yields no threshold", 0.0, 0, 288, 0, boundNone),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes above the fleet size is clamped to it
		Entry("maxNodes above the fleet size is clamped to it", 0.0, 1000, 288, 288, boundFleetSize),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage above 100 is clamped to the fleet size
		Entry("percentage above 100 is clamped to the fleet size", 150.0, 0, 288, 288, boundFleetSize),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage large enough to overflow int still clamps
		Entry("percentage large enough to overflow int still clamps", 3.3e18, 0, 288, 288, boundFleetSize),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/maxNodes equal to the fleet size still binds as maxNodes
		Entry("maxNodes equal to the fleet size still binds as maxNodes", 0.0, 288, 288, 288, boundMaxNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestTripThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage of 100 is exactly the fleet size and is not clamped
		Entry("percentage of 100 is exactly the fleet size and is not clamped", 100.0, 0, 288, 288, boundPercentage),
	)

	DescribeTable("resolves the standing bounds to the threshold of the fleet",
		func(maxCordonedNodes int, maxCordonedPercentage float64, totalNodes, wantThreshold int, wantBound Bound) {
			b := &SlidingWindowBreaker{cfg: Config{
				TripMaxCordonedNodes:      maxCordonedNodes,
				TripMaxCordonedPercentage: maxCordonedPercentage,
			}}

			threshold, bound := b.standingThreshold(totalNodes)

			Expect(threshold).To(Equal(wantThreshold))
			Expect(bound).To(Equal(wantBound))
		},
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute only, unchanged from previous behaviour
		Entry("absolute only", 3, 0.0, 12, 3, boundMaxCordonedNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage tracks the fleet so a resize keeps the same share
		Entry("percentage tracks the fleet so a resize keeps the same share", 0, 25.0, 16, 4,
			boundMaxCordonedPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up, so 25 percent of 12 is 3
		Entry("percentage rounds up, so 25 percent of 12 is 3", 0, 25.0, 12, 3, boundMaxCordonedPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage rounds up rather than to zero on a small fleet
		Entry("percentage rounds up rather than to zero on a small fleet", 0, 1.0, 12, 1,
			boundMaxCordonedPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/both set, absolute is lower so it binds
		Entry("both set, absolute is lower so it binds", 3, 50.0, 287, 3, boundMaxCordonedNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/both set, percentage is lower so it binds
		Entry("both set, percentage is lower so it binds", 100, 1.0, 287, 3, boundMaxCordonedPercentage),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/fleet growth cannot raise the effective limit past the absolute bound
		Entry("fleet growth cannot raise the effective limit past the absolute bound", 10, 5.0, 1000, 10,
			boundMaxCordonedNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/neither bound set yields no threshold, which disables the lookup
		Entry("neither bound set yields no threshold, which disables the lookup", 0, 0.0, 12, 0, boundNone),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/absolute bound above the fleet size is NOT clamped
		Entry("absolute bound above the fleet size is not clamped", 1000, 0.0, 288, 1000, boundMaxCordonedNodes),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestStandingThreshold_ConfiguredBounds_ReturnsEffectiveThreshold/percentage large enough to overflow int still clamps
		Entry("percentage large enough to overflow int still clamps", 0, 3.3e18, 288, 288, boundFleetSize),
	)

	DescribeTable("rejects the bounds that cannot limit",
		func(percentage float64, maxNodes int, wantErr string) {
			err := Config{TripPercentage: percentage, TripMaxNodes: maxNodes}.validateBounds()

			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())

				return
			}

			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/percentage only is valid
		Entry("percentage only is valid", 50.0, 0, ""),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/maxNodes only is valid
		Entry("maxNodes only is valid", 0.0, 5, ""),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/both set is valid
		Entry("both set is valid", 10.0, 20, ""),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/neither bound set is rejected
		Entry("neither bound set is rejected", 0.0, 0,
			"requires percentage, maxNodes, maxCordonedNodes or maxCordonedPercentage"),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/NaN percentage is rejected
		Entry("NaN percentage is rejected", math.NaN(), 0, "must be a finite number"),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/infinite percentage is rejected
		Entry("infinite percentage is rejected", math.Inf(1), 0, "must be a finite number"),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/negative percentage is rejected rather than ignored
		Entry("negative percentage is rejected rather than ignored", -10.0, 0, "percentage must not be negative"),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/negative maxNodes is rejected rather than ignored
		Entry("negative maxNodes is rejected rather than ignored", 0.0, -10, "maxNodes must not be negative"),
		// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_RejectsConfigsThatCannotLimit/negative maxNodes is rejected even with a valid percentage
		Entry("negative maxNodes is rejected even with a valid percentage", 50.0, -1, "maxNodes must not be negative"),
	)

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_StandingBoundOnly_IsAccepted
	It("accepts the standing bound as the only bound", func() {
		Expect(Config{TripMaxCordonedNodes: 5}.validateBounds()).To(Succeed(),
			"the standing bound alone satisfies the requirement of at least one bound")

		Expect(Config{TripMaxCordonedNodes: -1}.validateBounds()).To(
			MatchError(ContainSubstring("maxCordonedNodes must not be negative")))
	})

	// NVSentinel: fault-quarantine/pkg/breaker/breaker_test.go: TestValidateBounds_StandingPercentage
	It("accepts the standing percentage as the only bound, and rejects one that cannot limit", func() {
		Expect(Config{TripMaxCordonedPercentage: 25}.validateBounds()).To(Succeed(),
			"the standing percentage alone satisfies the requirement of at least one bound")

		Expect(Config{TripMaxCordonedPercentage: -1}.validateBounds()).To(
			MatchError(ContainSubstring("maxCordonedPercentage must not be negative")))
		Expect(Config{TripMaxCordonedPercentage: math.NaN()}.validateBounds()).To(
			MatchError(ContainSubstring("maxCordonedPercentage must be a finite number")))
		Expect(Config{TripMaxCordonedPercentage: math.Inf(1)}.validateBounds()).To(
			MatchError(ContainSubstring("maxCordonedPercentage must be a finite number")))
	})
})

var _ = Describe("The Client of the breakers", func() {
	configMapOf := func(ctx context.Context, name string) *corev1.ConfigMap {
		cm := &corev1.ConfigMap{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Namespace: configMapNamespace, Name: name}, cm)).To(Succeed())

		return cm
	}

	It("writes the state with an apply, which keeps the fields of other writers and needs no retry after their writes",
		func(ctx SpecContext) {
			name := uniqueName("circuit-breaker")
			deleteConfigMapAfterSpec(name)
			c := newClient()
			Expect(c.EnsureCircuitBreakerConfigMap(ctx, name, configMapNamespace, StateClosed, nil)).To(Succeed())

			cm := configMapOf(ctx, name)
			cm.Data["note"] = "set by an operator"
			Expect(env.Client.Update(ctx, cm)).To(Succeed())

			Expect(c.WriteCircuitBreakerState(ctx, name, configMapNamespace, StateTripped, nil)).To(Succeed())

			cm = configMapOf(ctx, name)
			Expect(cm.Data).To(HaveKeyWithValue("status", string(StateTripped)))
			Expect(cm.Data).To(HaveKeyWithValue("cursor", string(CursorModeResume)))
			Expect(cm.Data).To(HaveKeyWithValue("note", "set by an operator"))
		})

	It("returns the error of a write to a ConfigMap that is gone, creates nothing, and the next write goes on",
		func(ctx SpecContext) {
			name := uniqueName("circuit-breaker")
			deleteConfigMapAfterSpec(name)
			c := newClient()

			err := c.WriteCircuitBreakerState(ctx, name, configMapNamespace, StateTripped, nil)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
			Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Namespace: configMapNamespace,
				Name: name}, &corev1.ConfigMap{}))).To(BeTrue(), "the write creates no ConfigMap")

			Expect(c.EnsureCircuitBreakerConfigMap(ctx, name, configMapNamespace, StateClosed, nil)).To(Succeed())
			Expect(c.WriteCircuitBreakerState(ctx, name, configMapNamespace, StateTripped, nil)).To(Succeed())
			Expect(configMapOf(ctx, name).Data).To(HaveKeyWithValue("status", string(StateTripped)))
		})
})

// cordonNode cordons the node name, as a drain of an operator or an upgrade of a driver does.
func cordonNode(ctx context.Context, name string) error {
	_, err := env.Clientset.CoreV1().Nodes().Patch(ctx, name, types.MergePatchType,
		[]byte(`{"spec":{"unschedulable":true}}`), metav1.PatchOptions{})

	return err
}
