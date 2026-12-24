package breaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// errNotLoaded is the error of Tripped, Admit, Release and Forget before a load ends.
var errNotLoaded = errors.New("the circuit breakers are not loaded")

var (
	// mu guards the state of the package: loaded and state.
	mu sync.RWMutex

	// loaded is closed when a load ends. Reset makes a new one.
	loaded = make(chan struct{})

	// state is the state that the last load read, which the admissions change, or nil before a load ends.
	state *breakers
)

// Tripped reports whether a breaker of policy is TRIPPED, under the read lock; true with an error before a load.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.CurrentState
func Tripped(policy string) (bool, error) {
	mu.RLock()
	defer mu.RUnlock()

	if state == nil {
		return true, errNotLoaded
	}

	policyBreakers := state.policies[policy]

	return policyBreakers != nil && policyBreakers.tripped(), nil
}

// Admit reserves the slots of nodeName in policy under the write lock, or refuses with false when a breaker is TRIPPED.
func Admit(ctx context.Context, policy, nodeName string) (bool, error) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return false, errNotLoaded
	}

	policyBreakers := state.policies[policy]
	if policyBreakers == nil {
		return true, nil
	}

	if policyBreakers.tripped() {
		klog.FromContext(ctx).V(2).Info("Refused the quarantine: a circuit breaker of the policy is TRIPPED",
			"policy", policy,
			"node", nodeName)

		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	now := time.Now()
	if policyBreakers.reserved(nodeName, now) {
		return true, nil
	}

	totalNodes, err := countNodes(ctx, state.cache)
	if err != nil {
		return false, fmt.Errorf("failed to count the nodes: %w", err)
	}

	tripped, err := policyBreakers.trip(ctx, nodeName, totalNodes, now)
	if err != nil {
		return false, fmt.Errorf("failed to check the bounds of PipelinePolicy %s: %w", policy, err)
	}

	if tripped {
		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	policyBreakers.reserve(ctx, nodeName, now)

	return true, nil
}

// Release removes the quarantined slot of nodeName from the breakers of policy, under the write lock.
func Release(ctx context.Context, policy, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	if policyBreakers := state.policies[policy]; policyBreakers != nil {
		policyBreakers.release(ctx, nodeName)
	}

	return nil
}

// Forget removes the quarantined slot of nodeName from the breakers of each policy, for a node whose Incident is gone.
func Forget(ctx context.Context, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	for _, policyBreakers := range state.policies {
		policyBreakers.release(ctx, nodeName)
	}

	return nil
}

// Reset drops the state of the package, as a new process has it: the functions fail until the next load ends.
func Reset() {
	mu.Lock()
	defer mu.Unlock()

	state = nil
	loaded = make(chan struct{})
}

// install makes loadedState the state of the package, and ends the wait of the stages for the first load.
func install(loadedState *breakers) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		close(loaded)
	}

	state = loadedState
}

// tripped reports whether a breaker of the policy is TRIPPED.
func (p *policyBreakers) tripped() bool {
	for _, breaker := range p.breakers {
		if breaker.state == StateTripped {
			return true
		}
	}

	return false
}

// reserved reports whether the policy counts nodeName already: in its quarantined slots and in each window.
func (p *policyBreakers) reserved(nodeName string, now time.Time) bool {
	if !p.quarantined.Has(nodeName) {
		return false
	}

	for _, breaker := range p.breakers {
		if !breaker.windowed() {
			continue
		}

		breaker.slideWindow(now)

		if _, counted := breaker.nodeToIndex[nodeName]; !counted {
			return false
		}
	}

	return true
}

// trip checks the bounds of each breaker for the admission of nodeName, and trips the first breaker that it passes.
func (p *policyBreakers) trip(ctx context.Context, nodeName string, totalNodes int, now time.Time) (bool, error) {
	if totalNodes == 0 {
		return false, nil
	}

	for _, breaker := range p.breakers {
		reached, err := breaker.boundReached(ctx, p.quarantined, nodeName, totalNodes, now)
		if err != nil {
			return false, fmt.Errorf("failed to check breaker %s: %w", breaker.circuitBreaker.Name, err)
		}

		if !reached {
			continue
		}

		breaker.state = StateTripped
		breaker.recordState()

		klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED: the new quarantines of the policy wait for a reset",
			"policy", p.policy,
			"breaker", breaker.circuitBreaker.Name,
			"configMap", p.policy,
			"node", nodeName,
			"totalNodes", totalNodes)

		return true, nil
	}

	return false, nil
}

// storeTrip writes the states of the breakers when the ConfigMap does not keep a trip yet.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.ForceState
func (p *policyBreakers) storeTrip(ctx context.Context, configMaps typedcorev1.ConfigMapInterface) error {
	unwritten := false

	for _, breaker := range p.breakers {
		if breaker.state != breaker.storedState {
			unwritten = true
		}
	}

	if !unwritten {
		return nil
	}

	if err := p.store(ctx, configMaps); err != nil {
		return fmt.Errorf("failed to write the trip of PipelinePolicy %s: %w", p.policy, err)
	}

	klog.FromContext(ctx).Info("Wrote the state of the circuit breakers",
		"policy", p.policy,
		"configMap", p.policy,
		"state", StateTripped)

	return nil
}

// reserve adds nodeName to each window at now and to the quarantined slots of the policy.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (p *policyBreakers) reserve(ctx context.Context, nodeName string, now time.Time) {
	for _, breaker := range p.breakers {
		breaker.addCordonEvent(nodeName, now)
	}

	p.quarantined.Insert(nodeName)

	klog.FromContext(ctx).V(2).Info("Reserved the slots of the node in the circuit breakers",
		"policy", p.policy,
		"node", nodeName)
}

// release removes nodeName from the quarantined slots of the policy; the window keeps its cordon.
func (p *policyBreakers) release(ctx context.Context, nodeName string) {
	if !p.quarantined.Has(nodeName) {
		return
	}

	p.quarantined.Delete(nodeName)

	klog.FromContext(ctx).V(2).Info("Released the quarantined slot of the node in the circuit breakers",
		"policy", p.policy,
		"node", nodeName)
}

// countNodes returns the number of the Nodes of the cluster, from cache.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetTotalNodes
func countNodes(ctx context.Context, cache client.Reader) (int, error) {
	nodes := &corev1.NodeList{}
	if err := cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}
