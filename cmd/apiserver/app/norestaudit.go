package app

import (
	auditinternal "k8s.io/apiserver/pkg/apis/audit"
	kubeaudit "k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// noRESTAudit is the audit policy of an apiserver with no database, which writes no event for its API: it serves none.
type noRESTAudit struct{}

// EvaluatePolicyRule returns the level None for each request.
func (noRESTAudit) EvaluatePolicyRule(authorizer.Attributes) kubeaudit.RequestAuditConfig {
	return kubeaudit.RequestAuditConfig{Level: auditinternal.LevelNone}
}
