// Package breaker is the circuit breaker of the quarantine stage. A breaker trips when the stage quarantines too many
// nodes, and stays TRIPPED until an operator resets its ConfigMap. It counts the cordons in a time window that moves
// forward each second. It ports the breaker package of fault-quarantine of NVSentinel, but counts all the nodes of the
// cluster, not only the nodes with a GPU label.
package breaker

// NVSentinel: fault-quarantine/pkg/breaker/breaker.go

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
)

// NewSlidingWindowBreaker returns a circuit breaker of cfg. It creates the ConfigMap of the breaker when it does not
// exist, and starts in the state of the ConfigMap. When it cannot read that state, the breaker starts CLOSED.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: NewSlidingWindowBreaker
func NewSlidingWindowBreaker(ctx context.Context, cfg Config) (*SlidingWindowBreaker, error) {
	if err := cfg.validateBounds(); err != nil {
		return nil, fmt.Errorf("validate circuit breaker bounds: %w", err)
	}

	// The window has one bucket for each second. A window that is not positive gives no bucket, and a panic at the
	// first cordon.
	if cfg.Window <= 0 {
		return nil, fmt.Errorf("circuit breaker window must be a positive duration, got %s", cfg.Window)
	}

	numBuckets := int((cfg.Window + time.Second - 1) / time.Second)
	b := &SlidingWindowBreaker{
		cfg:          cfg,
		bucketSize:   time.Second,
		buckets:      make([]int, numBuckets),
		startTime:    time.Now(),
		state:        StateClosed,
		nodeToIndex:  make(map[string]int),
		indexToNodes: make(map[int]map[string]bool),
	}

	for i := range numBuckets {
		b.indexToNodes[i] = make(map[string]bool)
	}

	err := cfg.K8sClient.EnsureCircuitBreakerConfigMap(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace, StateClosed,
		cfg.Owner)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error ensuring circuit breaker config map")
		return nil, fmt.Errorf("error ensuring circuit breaker config map: %w", err)
	}

	state, err := cfg.K8sClient.ReadCircuitBreakerState(ctx, cfg.ConfigMapName, cfg.ConfigMapNamespace)
	if err == nil {
		if state == StateClosed || state == StateTripped {
			b.state = state
		}
	}

	b.recordState(b.state)

	return b, nil
}

// slideWindow moves the window forward to now, one bucket for each second, and forgets the cordons that leave the
// window. The caller holds mu.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.slideWindow
func (b *SlidingWindowBreaker) slideWindow(now time.Time) {
	elapsed := now.Sub(b.startTime)
	if elapsed <= 0 {
		return
	}

	steps := int(elapsed / b.bucketSize)
	if steps >= len(b.buckets) {
		// After a whole window, no cordon stays.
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

	// Each step moves the counts and the nodes back by one bucket. The nodes of bucket 0 leave the window.
	for range steps {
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

// AddCordonEvent records a cordon of the node in the newest bucket. A node with an earlier cordon in the window moves
// to the newest bucket, so the window counts it once. It is safe for concurrent use.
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

// Bound names the limit that gives the threshold of a breaker, for the logs.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: Bound
type Bound string

// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: boundNone
const (
	// boundNone means that no bound is set.
	boundNone       Bound = ""
	boundPercentage Bound = "percentage"
	boundMaxNodes   Bound = "maxNodes"
	// boundFleetSize means that a bound was above the number of nodes, and the threshold is that number.
	boundFleetSize Bound = "fleetSize"
	// boundMaxCordonedNodes means that the nodes in quarantine tripped the breaker, not the cordons in Window.
	boundMaxCordonedNodes Bound = "maxCordonedNodes"
	// boundMaxCordonedPercentage is the percentage form of boundMaxCordonedNodes.
	boundMaxCordonedPercentage Bound = "maxCordonedPercentage"
	// boundNoGPUNodes means that the cluster has no node, and a node with a cordon in the window still exists.
	boundNoGPUNodes Bound = "noGPUNodes"
)

// resolveThreshold returns the number of nodes of a percentage bound and an absolute bound, and the bound that gives
// it. When both bounds are set, the lower one applies. With no bound, it returns boundNone. It clamps a percentage
// above 100 to totalNodes, because the int conversion is not safe. The callers decide about an absolute bound above
// totalNodes.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: resolveThreshold
func resolveThreshold(
	totalNodes int, percentage float64, percentageBound Bound, maxNodes int, maxNodesBound Bound,
) (int, Bound) {
	threshold, bound := 0, boundNone

	if percentage > 0 {
		// The comparison uses floats: the int conversion of a value above math.MaxInt is implementation-defined.
		scaled := math.Ceil(float64(totalNodes) * percentage / 100)
		if scaled > float64(totalNodes) {
			threshold, bound = totalNodes, boundFleetSize
		} else {
			threshold, bound = int(scaled), percentageBound
		}
	}

	if maxNodes > 0 && (threshold == 0 || maxNodes < threshold) {
		threshold = maxNodes
		bound = maxNodesBound
	}

	return threshold, bound
}

// tripThreshold returns the number of cordons in the window that trips the breaker, and the bound that gives it.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.tripThreshold
func (b *SlidingWindowBreaker) tripThreshold(totalNodes int) (int, Bound) {
	threshold, bound := resolveThreshold(totalNodes, b.cfg.TripPercentage, boundPercentage,
		b.cfg.TripMaxNodes, boundMaxNodes)

	// The window cannot reach a threshold above totalNodes, and the breaker would never trip. The clamp makes the
	// breaker trip when each node has a cordon in the window.
	if threshold > totalNodes {
		threshold = totalNodes
		bound = boundFleetSize
	}

	return threshold, bound
}

// standingThreshold returns the number of nodes in quarantine that trips the breaker, and the bound that gives it, from
// the cordoned bounds. Unlike tripThreshold, it does not clamp the threshold to totalNodes. The Incident of a deleted
// Node can still hold a quarantine, so the count can be above totalNodes. A clamp would then trip the breaker with no
// cause.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingThreshold
func (b *SlidingWindowBreaker) standingThreshold(totalNodes int) (int, Bound) {
	return resolveThreshold(totalNodes, b.cfg.TripMaxCordonedPercentage, boundMaxCordonedPercentage,
		b.cfg.TripMaxCordonedNodes, boundMaxCordonedNodes)
}

// standingBoundReached reports whether the number of nodes in quarantine reached threshold, and returns that number for
// the logs. threshold and bound come from standingThreshold. With boundNone, it reads nothing and returns -1.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.standingBoundReached
func (b *SlidingWindowBreaker) standingBoundReached(
	ctx context.Context, threshold int, bound Bound,
) (int, bool, error) {
	if bound == boundNone {
		return -1, false, nil
	}

	cordonedNodes, err := b.cfg.K8sClient.GetCordonedNodes(ctx)
	if err != nil {
		return -1, false, fmt.Errorf("failed to get cordoned node count: %w", err)
	}

	return cordonedNodes, cordonedNodes >= threshold, nil
}

// IsTripped reports whether the breaker stops the quarantines. It returns true when the breaker is TRIPPED, or when a
// bound trips it now: the cordons in the window, or the nodes in quarantine. A trip writes TRIPPED to the ConfigMap. In
// a cluster with no node, isTrippedByRecentCordons decides.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.IsTripped
func (b *SlidingWindowBreaker) IsTripped(ctx context.Context) (bool, error) {
	b.mu.RLock()

	if b.state == StateTripped {
		b.mu.RUnlock()

		return true, nil
	}

	b.mu.RUnlock()

	start := time.Now()

	totalNodes, err := b.getTotalNodes(ctx)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to get total nodes")

		return false, fmt.Errorf("failed to get total nodes: %w", err)
	}

	if totalNodes == 0 {
		return b.isTrippedByRecentCordons(ctx)
	}

	now := time.Now()

	b.mu.Lock()

	b.slideWindow(now)
	recentCordonedNodes := b.sumBuckets()
	threshold, bindingBound := b.tripThreshold(totalNodes)
	// With no window bound, the threshold is 0, and >= would always trip. Thus the check needs a window bound.
	shouldTrip := bindingBound != boundNone && recentCordonedNodes >= threshold

	b.mu.Unlock()

	// The cordoned bounds count only when the window bounds do not trip the breaker. Thus a failed count of the
	// quarantines cannot stop a trip of the window bounds.
	cordonedNodes := -1

	if !shouldTrip {
		standingLimit, standingBound := b.standingThreshold(totalNodes)

		var reached bool

		cordonedNodes, reached, err = b.standingBoundReached(ctx, standingLimit, standingBound)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to get cordoned node count")

			return false, err
		}

		if reached {
			threshold, bindingBound = standingLimit, standingBound
			shouldTrip = true
		}
	}

	b.recordCheck(recentCordonedNodes, threshold, bindingBound, start)

	klog.FromContext(ctx).V(4).Info("Recent cordoned nodes status",
		"configMap", b.cfg.ConfigMapName,
		"recentCordonedNodes", recentCordonedNodes,
		"cordonedNodes", cordonedNodes,
		"totalNodes", totalNodes,
		"tripPercentage", b.cfg.TripPercentage,
		"tripMaxNodes", b.cfg.TripMaxNodes,
		"tripMaxCordonedNodes", b.cfg.TripMaxCordonedNodes,
		"tripMaxCordonedPercentage", b.cfg.TripMaxCordonedPercentage,
		"threshold", threshold,
		"bindingBound", bindingBound)

	if shouldTrip {
		klog.FromContext(ctx).Info("Circuit breaker tripped", "configMap", b.cfg.ConfigMapName,
			"threshold", threshold, "bindingBound", bindingBound, "recentCordonedNodes", recentCordonedNodes,
			"cordonedNodes", cordonedNodes, "totalNodes", totalNodes)

		err := b.forceState(ctx, StateTripped)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Error forcing circuit breaker state to TRIPPED")
			return true, fmt.Errorf("error forcing circuit breaker state to TRIPPED: %w", err)
		}

		return true, nil
	}

	return false, nil
}

// forceState sets the state of the breaker, and writes it to the ConfigMap. It is safe for concurrent use.
//
// A ConfigMap that is gone is not an error. The garbage collector deletes it with its PipelinePolicy, but the
// controller keeps the policy until it restarts. The breaker keeps the state until the restart, and the pass goes on.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.ForceState
func (b *SlidingWindowBreaker) forceState(ctx context.Context, s State) error {
	b.mu.Lock()
	b.state = s
	b.mu.Unlock()

	b.recordState(s)

	err := b.cfg.K8sClient.WriteCircuitBreakerState(
		ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace, s, b.cfg.Owner)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).Info("The ConfigMap of the circuit breaker is gone: the breaker keeps the state until "+
			"the controller restarts", "configMap", b.cfg.ConfigMapName, "state", s)

		return nil
	}

	if err != nil {
		klog.FromContext(ctx).Error(err, "Error writing circuit breaker state")
		return fmt.Errorf("error writing circuit breaker state: %w", err)
	}

	klog.FromContext(ctx).Info("ForceState changed", "configMap", b.cfg.ConfigMapName, "state", s)

	return nil
}

// GetCursorMode returns the cursor of the ConfigMap of the breaker.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.GetCursorMode
func (b *SlidingWindowBreaker) GetCursorMode(ctx context.Context) (CursorMode, error) {
	return b.cfg.K8sClient.ReadCursorMode(ctx, b.cfg.ConfigMapName, b.cfg.ConfigMapNamespace)
}

// getTotalNodes returns the number of nodes of the cluster, from the node cache.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.getTotalNodes
func (b *SlidingWindowBreaker) getTotalNodes(ctx context.Context) (int, error) {
	totalNodes, err := b.cfg.K8sClient.GetTotalNodes(ctx)
	if err != nil {
		return 0, fmt.Errorf("GetTotalNodes failed: %w", err)
	}

	return totalNodes, nil
}

// isTrippedByRecentCordons decides the trip in a cluster with no node. It trips the breaker when a node with a cordon
// in the window still exists. A deleted node does not trip it: the replacement of the last node leaves a cordon in the
// window and no node. Else the breaker stays CLOSED.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.isTrippedByRecentCordons
func (b *SlidingWindowBreaker) isTrippedByRecentCordons(ctx context.Context) (bool, error) {
	b.mu.Lock()
	b.slideWindow(time.Now())
	recentCordonedNodes := slices.Collect(maps.Keys(b.nodeToIndex))
	b.mu.Unlock()

	presentNode := ""

	for _, name := range recentCordonedNodes {
		exists, err := b.cfg.K8sClient.NodeExists(ctx, name)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to check whether a cordoned node exists", "node", name)

			return false, fmt.Errorf("failed to check whether node %s exists: %w", name, err)
		}

		if exists {
			presentNode = name

			break
		}
	}

	if presentNode == "" {
		return false, nil
	}

	klog.FromContext(ctx).Error(nil, "Circuit breaker: nodes were cordoned but no nodes are counted; tripping",
		"recentCordonedNodes", len(recentCordonedNodes), "node", presentNode, "bound", boundNoGPUNodes)

	if err := b.forceState(ctx, StateTripped); err != nil {
		return true, fmt.Errorf("error forcing circuit breaker state to TRIPPED: %w", err)
	}

	return true, nil
}
