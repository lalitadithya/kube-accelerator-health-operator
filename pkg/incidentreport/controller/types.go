package controller

import (
	"time"
)

// eventReason is the reason of the `Warning` Event of a failed reconcile of the controller.
const eventReason = "IncidentReportReconcileFailed"

// maxAge is the age at which the controller deletes an IncidentReport.
const maxAge = time.Hour
