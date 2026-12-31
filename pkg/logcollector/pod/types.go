package pod

import (
	"time"
)

// Timeout is the time from the creation of a pod to its end: the activeDeadlineSeconds of the pod.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.checkLogCollectorTimedOut
const Timeout = 5 * time.Minute
