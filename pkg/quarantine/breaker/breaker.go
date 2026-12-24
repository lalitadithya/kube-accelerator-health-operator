package breaker

// NVSentinel: fault-quarantine/pkg/breaker/breaker.go

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/klog/v2"
)

// NewSlidingWindowBreaker creates the ConfigMap of cfg when it does not exist, and returns a breaker in its state.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: NewSlidingWindowBreaker
func NewSlidingWindowBreaker(ctx context.Context, cfg Config) (*SlidingWindowBreaker, error) {
	err := cfg.K8sClient.EnsureCircuitBreakerConfigMap(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace, cfg.Owner)
	if err != nil {
		return nil, fmt.Errorf("failed to get or create the ConfigMap: %w", err)
	}

	state, err := cfg.K8sClient.ReadCircuitBreakerState(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace)
	if err != nil {
		return nil, fmt.Errorf("failed to read the state: %w", err)
	}

	if state != StateClosed && state != StateTripped {
		return nil, fmt.Errorf("the ConfigMap %s has the unknown state %q", cfg.ConfigMapName, state)
	}

	numBuckets := int((cfg.Window + time.Second - 1) / time.Second)
	breaker := &SlidingWindowBreaker{
		cfg:          cfg,
		bucketSize:   time.Second,
		buckets:      make([]int, numBuckets),
		startTime:    time.Now(),
		state:        state,
		nodeToIndex:  make(map[string]int),
		indexToNodes: make(map[int]map[string]bool),
	}

	for i := range numBuckets {
		breaker.indexToNodes[i] = make(map[string]bool)
	}

	breaker.recordState(state)

	return breaker, nil
}

// slideWindow moves the window forward to now, and forgets the cordons that leave it; the caller holds mu.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.slideWindow
func (b *SlidingWindowBreaker) slideWindow(now time.Time) {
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

// AddCordonEvent records a cordon of the node in the newest bucket, and moves an earlier cordon of the node there.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.AddCordonEvent
func (b *SlidingWindowBreaker) AddCordonEvent(nodeName string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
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

// sumBuckets returns the number of cordons in the window. The caller holds mu.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.sumBuckets
func (b *SlidingWindowBreaker) sumBuckets() int {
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

// tripThreshold returns the number of cordons in the window that trips the breaker, at most the number of nodes.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.tripThreshold
func (b *SlidingWindowBreaker) tripThreshold(totalNodes int) (int, error) {
	limit, err := nodesOf(b.cfg.MaxQuarantinedInWindow, totalNodes)
	if err != nil {
		return 0, fmt.Errorf("failed to read maxQuarantinedInWindow: %w", err)
	}

	return min(limit, totalNodes), nil
}

// standingBoundReached returns the bound maxQuarantined in nodes, the nodes in quarantine (-1: no bound), and a trip.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingThreshold
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingBoundReached
func (b *SlidingWindowBreaker) standingBoundReached(
	ctx context.Context,
	totalNodes int,
) (threshold, cordonedNodes int, reached bool, err error) {
	if threshold, err = nodesOf(b.cfg.MaxQuarantined, totalNodes); err != nil {
		return 0, -1, false, fmt.Errorf("failed to read maxQuarantined: %w", err)
	}

	if threshold == 0 {
		return 0, -1, false, nil
	}

	if cordonedNodes, err = b.cfg.K8sClient.GetCordonedNodes(ctx); err != nil {
		return threshold, -1, false, fmt.Errorf("failed to count the nodes in quarantine: %w", err)
	}

	return threshold, cordonedNodes, cordonedNodes >= threshold, nil
}

// IsTripped reports whether the breaker is TRIPPED or a bound trips it now; a trip writes TRIPPED to the ConfigMap.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.IsTripped
func (b *SlidingWindowBreaker) IsTripped(ctx context.Context) (bool, error) {
	b.mu.RLock()

	if b.state == StateTripped {
		b.mu.RUnlock()

		return true, nil
	}

	b.mu.RUnlock()

	reached, err := b.boundReached(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to check the bounds: %w", err)
	}

	if !reached {
		return false, nil
	}

	if err := b.trip(ctx); err != nil {
		return true, fmt.Errorf("failed to trip: %w", err)
	}

	return true, nil
}

// boundReached counts the nodes and the cordons, records the check, and reports whether a bound trips the breaker.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.getTotalNodes
func (b *SlidingWindowBreaker) boundReached(ctx context.Context) (bool, error) {
	logger := klog.FromContext(ctx)
	start := time.Now()

	totalNodes, err := b.cfg.K8sClient.GetTotalNodes(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to count the nodes: %w", err)
	}

	if totalNodes == 0 {
		return false, nil
	}

	threshold, err := b.tripThreshold(totalNodes)
	if err != nil {
		return false, fmt.Errorf("failed to find the window threshold: %w", err)
	}

	now := time.Now()

	b.mu.Lock()

	b.slideWindow(now)
	recentCordonedNodes := b.sumBuckets()

	b.mu.Unlock()

	reached := threshold > 0 && recentCordonedNodes >= threshold
	cordonedNodes := -1

	if !reached {
		var standingThreshold int

		standingThreshold, cordonedNodes, reached, err = b.standingBoundReached(ctx, totalNodes)
		if err != nil {
			return false, fmt.Errorf("failed to check the standing bound: %w", err)
		}

		if reached {
			threshold = standingThreshold
		}
	}

	b.recordCheck(recentCordonedNodes, threshold, start)

	logger.V(4).Info("Recent cordoned nodes status",
		"configMap", b.cfg.ConfigMapName,
		"recentCordonedNodes", recentCordonedNodes,
		"cordonedNodes", cordonedNodes,
		"totalNodes", totalNodes,
		"maxQuarantinedInWindow", b.cfg.MaxQuarantinedInWindow,
		"maxQuarantined", b.cfg.MaxQuarantined,
		"threshold", threshold)

	if reached {
		logger.Info("Circuit breaker tripped",
			"configMap", b.cfg.ConfigMapName,
			"threshold", threshold,
			"recentCordonedNodes", recentCordonedNodes,
			"cordonedNodes", cordonedNodes,
			"totalNodes", totalNodes)
	}

	return reached, nil
}

// trip sets the state of the breaker to TRIPPED, and writes it to the ConfigMap; a ConfigMap that is gone is no error.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.ForceState
func (b *SlidingWindowBreaker) trip(ctx context.Context) error {
	b.mu.Lock()
	b.state = StateTripped
	b.mu.Unlock()

	b.recordState(StateTripped)

	err := b.cfg.K8sClient.WriteCircuitBreakerState(
		ctx,
		b.cfg.ConfigMapName,
		b.cfg.ConfigMapNamespace,
		StateTripped,
		b.cfg.Owner,
	)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).Info("The ConfigMap of the circuit breaker is gone: the breaker keeps the state until "+
			"the controller restarts",
			"configMap", b.cfg.ConfigMapName,
			"state", StateTripped)

		return nil
	}

	if err != nil {
		return fmt.Errorf("failed to write the state %s: %w", StateTripped, err)
	}

	klog.FromContext(ctx).Info("Wrote the state of the circuit breaker",
		"configMap", b.cfg.ConfigMapName,
		"state", StateTripped)

	return nil
}
