package controller

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller/steps"
)

// maxSteps is the most recovery steps of the merged ladder of an entity: the limit of the ladder of one report.
const maxSteps = 16

// ladder is one entity of a plan with the steps of its merged recovery ladder, in order.
type ladder struct {
	// entity is the entity of the ladder.
	entity incidentv1alpha1.EntitySelector
	// steps are a Remediate, a CoolOff and a Validate for each recovery step, up to an Escalate or a Fail.
	steps []steps.Step
}

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "RemediationReconcileFailed"

// conditionType is the condition of the stage.
const conditionType = incidentv1alpha1.ConditionRemediated
