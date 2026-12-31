package controller

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "QuarantineReconcileFailed"

// conditionType is the condition of the stage.
const conditionType = incidentv1alpha1.ConditionQuarantined

// The kinds of the parts of a quarantine, in the label part of the metric partChanges.
const (
	// partCordon is the cordon.
	partCordon = "cordon"
	// partTaint is a taint.
	partTaint = "taint"
	// partLabel is a label.
	partLabel = "label"
)

// The directions of a change of a part, in the label direction of the metric partChanges.
const (
	// directionApplied is a part that a patch added to the Node.
	directionApplied = "applied"
	// directionRemoved is a part that a patch lifted from the Node.
	directionRemoved = "removed"
)
