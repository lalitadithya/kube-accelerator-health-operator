package remediationrequests

import (
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// StateRefused is the state of a RemediationRequest whose plugin set the condition Accepted to False.
const StateRefused sharedtypes.RequestState = "Refused"

// hashLength is the number of hex digits of the hash of an entity in a request name.
const hashLength = 16
