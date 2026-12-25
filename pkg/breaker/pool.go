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

// breakerMatch is the match of the rule of a breaker as package ruleset compiles it.
type breakerMatch struct {
	// name is the name of the rule as policy/rule, such as gpu-nodes/default.
	name string

	// match is the match of the rule.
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

// pool counts the Nodes that the rule of a breaker can quarantine: the Nodes that the Node rules of its match select.
type pool struct {
	// name is the name of the rule as policy/rule, such as gpu-nodes/default.
	name string

	// match evaluates the match of the rule, with each Incident rule as a match.
	match *ruleset.Evaluator[breakerMatch]

	// nodes counts the Nodes of the informer that the pool has.
	nodes atomic.Int64

	// failed counts the Nodes of the informer on which the match fails.
	failed atomic.Int64
}

// newPool returns the empty pool of rule of policy, with the match of the rule compiled.
func newPool(policy string, rule *incidentv1alpha1.PipelineRule) (*pool, error) {
	name := incidentv1alpha1.RuleName(policy, rule.Name)

	match, err := ruleset.Compile([]breakerMatch{{name: name, match: rule.Match}})
	if err != nil {
		return nil, fmt.Errorf("failed to compile the match: %w", err)
	}

	return &pool{name: name, match: match}, nil
}

// selects reports whether the pool has node: the match of the rule selects node when each Incident rule matches.
func (p *pool) selects(ctx context.Context, node *corev1.Node) (bool, error) {
	matched, _, err := p.match.Matching(ctx, matchStage, ruleset.Input{Node: node, AnyEntry: true}, nil)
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
		klog.FromContext(ctx).Error(err, "The match of the rule of a circuit breaker fails on a Node: the breaker "+
			"refuses the new quarantines",
			"rule", p.name,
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
