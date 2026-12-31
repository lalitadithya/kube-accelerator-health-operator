package breaker

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
)

// nodeCounter is the handler of the Node informer that keeps the counts of the pools, with no lock.
type nodeCounter struct {
	// ctx is the context of the load, for the evaluations of the matches and the logs.
	ctx context.Context

	// pools are the pools of all the breakers.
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
