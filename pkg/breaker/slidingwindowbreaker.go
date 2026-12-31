package breaker

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// slidingWindowBreaker is the circuit breaker of a rule: its bounds, its window of 1-second buckets, and its state.
// NVSentinel: fault-quarantine/pkg/breaker/types.go: slidingWindowBreaker
type slidingWindowBreaker struct {
	// policy is the name of the policy of the rule, for the metric labels.
	policy string

	// rule is the name of the rule, which names the breaker, its ConfigMap, the logs and the metrics.
	rule string

	// circuitBreaker is the circuit breaker of the rule: its window and its bounds.
	circuitBreaker incidentv1alpha1.CircuitBreakerPolicy

	// pool counts the Nodes that the rule can quarantine. The handler of the Node informer changes it with no lock.
	pool *pool

	// quarantined are the quarantined slots: the nodes of the pool whose quarantine holds or has a reservation.
	quarantined sets.Set[string]

	// bucketSize is the duration of a bucket: one second.
	bucketSize time.Duration

	// buckets counts the cordons of each bucket, from the oldest to the newest; empty with no maxQuarantinedInWindow.
	buckets []int

	// startTime is the start of the newest bucket after the last slide, in whole seconds.
	startTime time.Time

	// nodeToIndex gives the bucket of the last cordon of each node, so the window counts each node once.
	nodeToIndex map[string]int

	// indexToNodes gives the nodes of each bucket.
	indexToNodes map[int]map[string]bool

	// state is CLOSED or TRIPPED.
	state State

	// storedState is the state that the ConfigMap had at the last read or write of the package, or empty for none.
	storedState State

	// uid is the UID of the ConfigMap that the load read.
	uid types.UID
}

// reserved reports whether the breaker counts nodeName already: in its quarantined slots and in its window.
func (b *slidingWindowBreaker) reserved(nodeName string, now time.Time) bool {
	if !b.quarantined.Has(nodeName) {
		return false
	}

	if !b.windowed() {
		return true
	}

	b.slideWindow(now)

	_, counted := b.nodeToIndex[nodeName]

	return counted
}

// reserve adds nodeName to the window of the breaker at now and to its quarantined slots, and records the window.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (b *slidingWindowBreaker) reserve(ctx context.Context, nodeName string, now time.Time) {
	b.addCordonEvent(nodeName, now)
	b.quarantined.Insert(nodeName)
	b.recordUtilization()

	klog.FromContext(ctx).V(2).Info("Reserved the slots of the node in the circuit breaker",
		"breaker", b.rule,
		"node", nodeName)
}

// trip checks the bounds of the breaker for the admission of nodeName, and trips the breaker when the node passes one.
func (b *slidingWindowBreaker) trip(ctx context.Context, nodeName string, now time.Time) (bool, error) {
	totalNodes, err := b.pool.count()
	if err != nil {
		return false, fmt.Errorf("failed to count the nodes of breaker %s: %w", b.rule, err)
	}

	if totalNodes == 0 {
		return false, nil
	}

	reached, err := b.boundReached(ctx, nodeName, totalNodes, now)
	if err != nil {
		return false, fmt.Errorf("failed to check breaker %s: %w", b.rule, err)
	}

	if !reached {
		return false, nil
	}

	b.state = StateTripped
	b.recordState()

	klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED: the work of the rule waits for a reset",
		"breaker", b.rule,
		"configMap", ConfigMapName(b.rule),
		"node", nodeName,
		"totalNodes", totalNodes)

	return true, nil
}

// storeTrip writes the TRIPPED state of the breaker when its ConfigMap does not keep it yet.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.ForceState
func (b *slidingWindowBreaker) storeTrip(ctx context.Context, configMaps typedcorev1.ConfigMapInterface) error {
	if b.state == b.storedState {
		return nil
	}

	if err := b.store(ctx, configMaps); err != nil {
		return fmt.Errorf("failed to write the trip of breaker %s: %w", b.rule, err)
	}

	klog.FromContext(ctx).Info("Wrote the state of the circuit breaker",
		"breaker", b.rule,
		"configMap", ConfigMapName(b.rule),
		"state", b.state)

	return nil
}

// removeSlot removes nodeName from the quarantined slots of the breaker; the window keeps its cordon.
func (b *slidingWindowBreaker) removeSlot(ctx context.Context, nodeName string) {
	if !b.quarantined.Has(nodeName) {
		return
	}

	b.quarantined.Delete(nodeName)

	klog.FromContext(ctx).V(2).Info("Removed the quarantined slot of the node from the circuit breaker",
		"breaker", b.rule,
		"node", nodeName)
}
