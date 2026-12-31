package controller

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// collectingMessage starts the message of LogCollected while the pod of the plan runs: the name of the pod follows.
const collectingMessage = "Collecting the logs of the node in the pod "

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "LogCollectorReconcileFailed"

// conditionType is the condition of the stage.
const conditionType = incidentv1alpha1.ConditionLogCollected
