package nodecache

import (
	corev1 "k8s.io/api/core/v1"
)

// StripForRules removes from node, in place, what the Node rules of the QuarantinePolicies and the RemediationPolicies
// do not read: the status and the managed fields. The API keeps the status out of the rules. The quarantine stage and
// the remediation stage both evaluate the rules of the RemediationPolicies. One gets the Node from its cache, and one
// from the API server, so both strip the Node in the same way.
func StripForRules(node *corev1.Node) {
	node.Status = corev1.NodeStatus{}
	node.ManagedFields = nil
}
