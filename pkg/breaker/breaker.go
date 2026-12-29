package breaker

// NVSentinel: fault-quarantine/pkg/breaker/breaker.go

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// newSlidingWindowBreaker returns the CLOSED breaker of rule of policy, with an empty window and an empty pool.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: NewSlidingWindowBreaker
func newSlidingWindowBreaker(policy string, rule *incidentv1alpha1.PipelineRule) (*slidingWindowBreaker, error) {
	nodePool, err := newPool(policy, rule)
	if err != nil {
		return nil, fmt.Errorf("failed to create the pool: %w", err)
	}

	circuitBreaker := *rule.CircuitBreaker

	breaker := &slidingWindowBreaker{
		policy:         policy,
		rule:           rule.Name,
		circuitBreaker: circuitBreaker,
		pool:           nodePool,
		bucketSize:     time.Second,
		startTime:      time.Now(),
		state:          StateClosed,
		quarantined:    sets.New[string](),
		nodeToIndex:    make(map[string]int),
		indexToNodes:   make(map[int]map[string]bool),
	}

	if circuitBreaker.MaxQuarantinedInWindow == nil {
		return breaker, nil
	}

	window := circuitBreaker.Window
	if window == nil || window.Duration <= 0 {
		return nil, errors.New("maxQuarantinedInWindow needs a window of at least 1s")
	}

	numBuckets := int((window.Duration + time.Second - 1) / time.Second)
	breaker.buckets = make([]int, numBuckets)

	for i := range numBuckets {
		breaker.indexToNodes[i] = make(map[string]bool)
	}

	return breaker, nil
}

// slideWindow moves the window forward to now, and forgets the cordons that leave it; the caller holds mu.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.slideWindow
func (b *slidingWindowBreaker) slideWindow(now time.Time) {
	elapsed := now.Sub(b.startTime)
	if elapsed <= 0 {
		return
	}

	elapsedBuckets := int(elapsed / b.bucketSize)
	if elapsedBuckets >= len(b.buckets) {
		for i := range b.buckets {
			b.buckets[i] = 0
		}

		clear(b.nodeToIndex)

		for i := range b.indexToNodes {
			clear(b.indexToNodes[i])
		}

		b.startTime = now.Truncate(b.bucketSize)

		return
	}

	for range elapsedBuckets {
		if expiredNodes, ok := b.indexToNodes[0]; ok {
			for nodeName := range expiredNodes {
				delete(b.nodeToIndex, nodeName)
			}
		}

		copy(b.buckets, b.buckets[1:])
		b.buckets[len(b.buckets)-1] = 0

		for i := range len(b.indexToNodes) - 1 {
			b.indexToNodes[i] = b.indexToNodes[i+1]
		}

		b.indexToNodes[len(b.indexToNodes)-1] = make(map[string]bool)

		for nodeName, index := range b.nodeToIndex {
			b.nodeToIndex[nodeName] = index - 1
		}

		b.startTime = b.startTime.Add(b.bucketSize)
	}
}

// addCordonEvent records a cordon of the node in the newest bucket, and moves an earlier cordon of the node there.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.AddCordonEvent
func (b *slidingWindowBreaker) addCordonEvent(nodeName string, now time.Time) {
	if !b.windowed() {
		return
	}

	b.slideWindow(now)

	currentBucketIndex := len(b.buckets) - 1

	if oldIndex, exists := b.nodeToIndex[nodeName]; exists {
		if oldBucketNodes, ok := b.indexToNodes[oldIndex]; ok {
			delete(oldBucketNodes, nodeName)

			b.buckets[oldIndex]--
		}
	}

	klog.V(4).Info("Adding node to current bucket",
		"node", nodeName,
		"bucket", currentBucketIndex)

	b.nodeToIndex[nodeName] = currentBucketIndex
	b.indexToNodes[currentBucketIndex][nodeName] = true
	b.buckets[currentBucketIndex]++
}

// windowed reports whether the breaker has the bound maxQuarantinedInWindow, and thus a window.
func (b *slidingWindowBreaker) windowed() bool {
	return b.circuitBreaker.MaxQuarantinedInWindow != nil
}

// sumBuckets returns the number of cordons in the window. The caller holds mu.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.sumBuckets
func (b *slidingWindowBreaker) sumBuckets() int {
	sum := 0

	for _, v := range b.buckets {
		sum += v
	}

	return sum
}

// nodesOf returns the number of nodes of limit for totalNodes, with a percentage rounded up, or 0 for no limit.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: resolveThreshold
func nodesOf(limit *intstr.IntOrString, totalNodes int) (int, error) {
	if limit == nil {
		return 0, nil
	}

	nodes, err := intstr.GetScaledValueFromIntOrPercent(limit, totalNodes, true)
	if err != nil {
		return 0, fmt.Errorf("failed to scale the limit %s: %w", limit, err)
	}

	return nodes, nil
}

// The bounds of the window limit of a breaker, in the label bound of its metric.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: boundFleetSize
const (
	// boundWindow is the bound maxQuarantinedInWindow.
	boundWindow = "maxQuarantinedInWindow"
	// boundFleetSize is the number of the nodes, when maxQuarantinedInWindow is more.
	boundFleetSize = "fleetSize"
)

// tripThreshold returns the number of cordons in the window that the breaker allows and its bound, at most the nodes.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.tripThreshold
func (b *slidingWindowBreaker) tripThreshold(totalNodes int) (int, string, error) {
	limit, err := nodesOf(b.circuitBreaker.MaxQuarantinedInWindow, totalNodes)
	if err != nil {
		return 0, "", fmt.Errorf("failed to read maxQuarantinedInWindow: %w", err)
	}

	if limit > totalNodes {
		return totalNodes, boundFleetSize, nil
	}

	return limit, boundWindow, nil
}

// boundReached reports whether nodeName, counted once, passes a bound of the breaker, and records the check from now.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.IsTripped
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingThreshold
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingBoundReached
func (b *slidingWindowBreaker) boundReached(
	ctx context.Context,
	nodeName string,
	totalNodes int,
	now time.Time,
) (bool, error) {
	defer func() { breakerCheckDuration.With(b.labels()).Observe(time.Since(now).Seconds()) }()

	threshold, bound, err := b.tripThreshold(totalNodes)
	if err != nil {
		return false, fmt.Errorf("failed to find the window threshold: %w", err)
	}

	b.slideWindow(now)

	recentCordonedNodes := b.sumBuckets()
	b.recordWindow(totalNodes, recentCordonedNodes, threshold, bound)

	windowNodes := recentCordonedNodes
	if _, counted := b.nodeToIndex[nodeName]; !counted {
		windowNodes++
	}

	reached := threshold > 0 && windowNodes > threshold
	cordonedNodes := b.quarantined.Len()

	if !b.quarantined.Has(nodeName) {
		cordonedNodes++
	}

	if !reached {
		standingThreshold, err := nodesOf(b.circuitBreaker.MaxQuarantined, totalNodes)
		if err != nil {
			return false, fmt.Errorf("failed to read maxQuarantined: %w", err)
		}

		b.recordStanding(cordonedNodes, standingThreshold)

		if standingThreshold > 0 && cordonedNodes > standingThreshold {
			reached, threshold = true, standingThreshold
		}
	}

	klog.FromContext(ctx).V(4).Info("Recent cordoned nodes status",
		"policy", b.policy,
		"breaker", b.rule,
		"node", nodeName,
		"recentCordonedNodes", recentCordonedNodes,
		"cordonedNodes", cordonedNodes,
		"totalNodes", totalNodes,
		"maxQuarantinedInWindow", b.circuitBreaker.MaxQuarantinedInWindow,
		"maxQuarantined", b.circuitBreaker.MaxQuarantined,
		"threshold", threshold)

	return reached, nil
}
