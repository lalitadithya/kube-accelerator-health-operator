package app

import (
	auditinternal "k8s.io/apiserver/pkg/apis/audit"
	"k8s.io/apiserver/pkg/audit"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// noRESTAudit is the audit policy of an apiserver with no database, which writes no event for its API: it serves none.
type noRESTAudit struct{}

// EvaluatePolicyRule returns the level None for each request.
func (noRESTAudit) EvaluatePolicyRule(authorizer.Attributes) audit.RequestAuditConfig {
	return audit.RequestAuditConfig{Level: auditinternal.LevelNone}
}
