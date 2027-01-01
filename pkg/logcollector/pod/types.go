package pod

import (
	"time"
)

// The name and the node of the pod of the dry run at the start.
const (
	// dryRunName is the name of the pod of the dry run.
	dryRunName = "log-collector-dry-run"
	// dryRunNode is the node of the pod of the dry run.
	dryRunNode = "log-collector-dry-run"
)

// Timeout is the time from the creation of a pod to its end: the activeDeadlineSeconds of the pod.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorTimedOut
const Timeout = 5 * time.Minute
