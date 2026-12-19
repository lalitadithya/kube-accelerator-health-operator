package nodecache

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// StripForRules removes from node, in place, what the Node rules of the PipelinePolicies do not read: the status and
// the managed fields. The API keeps the status out of the rules. The remediation and the revalidation stages get the
// Node from the API server, and strip it with this function. The quarantine stage gets the Node from its cache, which
// also drops the labels and the annotations that its rules do not read. A rule reads only the keys that the cache
// keeps, so it gives the same result in each stage.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func StripForRules(node *corev1.Node) {
	node.Status = corev1.NodeStatus{}
	node.ManagedFields = nil
}

// ReadForRules reads the Node named name with reader, a reader of the API server and not of a cache, and strips it as
// StripForRules does. The remediation and the revalidation stages read the Node of their rules with it.
// NVSentinel: fault-quarantine/pkg/informer/node_informer.go: NodeInformer.GetNodeDirect
func ReadForRules(ctx context.Context, reader client.Reader, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, fmt.Errorf("failed to read node %s from the API: %w", name, err)
	}

	StripForRules(node)

	return node, nil
}
