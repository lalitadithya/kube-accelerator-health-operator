package remediationrequests

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// hashLength is the number of hex digits of the hash of an entity in a request name.
const hashLength = 16

// RequestName returns the name <hash>-<action>-<occurrence> of the RemediationRequest and ValidationRequest of action.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RequestName
func RequestName(
	nodeName string,
	entity incidentv1alpha1.EntitySelector,
	action string,
	occurrence int32,
) string {
	sum := sha256.Sum256([]byte(nodeName + "/" + entity.Kind + "/" + entity.Match))
	hash := hex.EncodeToString(sum[:])[:hashLength]

	return hash + "-" + incidentv1alpha1.ActionDNSName(action) + "-" + strconv.FormatInt(int64(occurrence), 10)
}
