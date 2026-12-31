package controller

import (
	"time"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// maxNamedPods is the most pods that the condition Drained names.
const maxNamedPods = 5

// budgetRetry is the longest wait of a drain whose evictions the PodDisruptionBudgets refuse, as kubectl drain waits.
const budgetRetry = 5 * time.Second

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "DrainerReconcileFailed"

// conditionType is the condition of the stage.
const conditionType = incidentv1alpha1.ConditionDrained
