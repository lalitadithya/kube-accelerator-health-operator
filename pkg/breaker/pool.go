package breaker

import (
	"context"
	"fmt"
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// matchStage names the matches of the breakers in the metrics of the rule sets.
const matchStage = "circuit-breaker"

// breakerMatch is the match of a breaker as package ruleset compiles it.
type breakerMatch struct {
	// name is the name of the policy and of the breaker, such as gpu-nodes/fleet.
	name string

	// match is the match of the breaker.
	match incidentv1alpha1.Match
}

// Common returns the fields that every rule set has.
func (m breakerMatch) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: m.name, Match: m.match}
}

// place is the place of a Node in the pool of a breaker.
type place int

// The places of a Node in a pool.
const (
	// absent is the place of no Node: before its add and after its delete.
	absent place = iota
	// outside is the place of a Node that the match of the pool does not select.
	outside
	// inside is the place of a Node of the pool.
	inside
	// unknown is the place of a Node on which the match of the pool fails.
	unknown
)

// pool counts the Nodes that a breaker guards: the Nodes that its match selects, or all the Nodes with no match.
type pool struct {
	// name is the name of the policy and of the breaker, such as gpu-nodes/fleet.
	name string

	// match evaluates the match of the breaker, or is nil for a breaker with no match.
	match *ruleset.Evaluator[breakerMatch]

	// nodes counts the Nodes of the informer that the pool has.
	nodes atomic.Int64

	// failed counts the Nodes of the informer on which the match fails.
	failed atomic.Int64
}

// newPool returns the empty pool of circuitBreaker of policy, with its match compiled.
func newPool(policy string, circuitBreaker incidentv1alpha1.CircuitBreaker) (*pool, error) {
	nodePool := &pool{name: incidentv1alpha1.RuleName(policy, circuitBreaker.Name)}
	if circuitBreaker.Match == nil {
		return nodePool, nil
	}

	match, err := ruleset.Compile([]breakerMatch{{name: nodePool.name, match: *circuitBreaker.Match}})
	if err != nil {
		return nil, fmt.Errorf("failed to compile the match: %w", err)
	}

	nodePool.match = match

	return nodePool, nil
}

// selects reports whether the pool has node: each Node for no match, else the Nodes that the match selects.
func (p *pool) selects(ctx context.Context, node *corev1.Node) (bool, error) {
	if p.match == nil {
		return true, nil
	}

	matched, _, err := p.match.Matching(ctx, matchStage, ruleset.Input{Node: node}, nil)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate the match on node %s: %w", node.Name, err)
	}

	return len(matched) > 0, nil
}

// locate returns the place of node in the pool, absent for nil, and the error of a match that fails.
func (p *pool) locate(ctx context.Context, node *corev1.Node) (place, error) {
	if node == nil {
		return absent, nil
	}

	selected, err := p.selects(ctx, node)

	switch {
	case err != nil:
		return unknown, err
	case selected:
		return inside, nil
	default:
		return outside, nil
	}
}

// count returns the number of the Nodes of the pool, or an error while the match fails on a Node.
func (p *pool) count() (int, error) {
	if failed := p.failed.Load(); failed > 0 {
		return 0, fmt.Errorf("the match fails on %d of the nodes", failed)
	}

	return int(p.nodes.Load()), nil
}

// change moves a Node in the counts from the place of oldNode to that of newNode, and logs a match that starts to fail.
func (p *pool) change(ctx context.Context, oldNode, newNode *corev1.Node) {
	oldPlace, _ := p.locate(ctx, oldNode)
	newPlace, err := p.locate(ctx, newNode)

	if oldPlace == newPlace {
		return
	}

	p.add(oldPlace, -1)
	p.add(newPlace, 1)

	if err != nil {
		klog.FromContext(ctx).Error(err, "The match of a circuit breaker fails on a Node: the breaker refuses the "+
			"new quarantines",
			"breaker", p.name,
			"node", newNode.Name)
	}
}

// add adds delta to the count of the place.
func (p *pool) add(nodePlace place, delta int64) {
	switch nodePlace {
	case inside:
		p.nodes.Add(delta)
	case unknown:
		p.failed.Add(delta)
	case absent, outside:
	}
}

// nodeCounter is the handler of the Node informer that keeps the counts of the pools, with no lock.
type nodeCounter struct {
	// ctx is the context of the load, for the evaluations of the matches and the logs.
	ctx context.Context

	// pools are the pools of the breakers of all the policies.
	pools []*pool
}

// OnAdd adds the Node to the counts.
func (c nodeCounter) OnAdd(obj any, _ bool) {
	c.change(nil, obj)
}

// OnUpdate moves the Node in the counts when the match of the old and of the new Node differ.
func (c nodeCounter) OnUpdate(oldObj, newObj any) {
	c.change(oldObj, newObj)
}

// OnDelete removes the Node from the counts, also the Node of a tombstone.
func (c nodeCounter) OnDelete(obj any) {
	if tombstone, isTombstone := obj.(toolscache.DeletedFinalStateUnknown); isTombstone {
		obj = tombstone.Obj
	}

	c.change(obj, nil)
}

// change moves a Node in the counts of each pool from the place of oldObj to the place of newObj; nil has no place.
func (c nodeCounter) change(oldObj, newObj any) {
	oldNode, _ := oldObj.(*corev1.Node)
	newNode, _ := newObj.(*corev1.Node)

	for _, nodePool := range c.pools {
		nodePool.change(c.ctx, oldNode, newNode)
	}
}
