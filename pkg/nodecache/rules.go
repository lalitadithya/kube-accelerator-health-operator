package nodecache

import (
	corev1 "k8s.io/api/core/v1"
)

// StripForRules removes from node, in place, what the Node rules of the QuarantinePolicies and of the
// RemediationPolicies do not read: the status, which the API keeps out of the rules, and the managed fields. The
// quarantine stage and the remediation stage both evaluate rules of the RemediationPolicies, one from its Node cache
// and one from the API server, so both give the rules the same Node.
func StripForRules(node *corev1.Node) {
	node.Status = corev1.NodeStatus{}
	node.ManagedFields = nil
}
