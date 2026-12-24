package remediationrequests

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// hashLength is the number of hex digits of the hash of an entity in a request name.
const hashLength = 16

// RequestName returns the name <hash>-<action> of the RemediationRequest and the ValidationRequest of action on entity.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RequestName
func RequestName(nodeName string, entity incidentv1alpha1.EntitySelector, action string) string {
	sum := sha256.Sum256([]byte(nodeName + "/" + entity.Kind + "/" + entity.Match))

	return hex.EncodeToString(sum[:])[:hashLength] + "-" + dnsAction(action)
}

// dnsAction returns action in the form of a DNS name: lower case, with a hyphen in place of each underscore.
func dnsAction(action string) string {
	return strings.ReplaceAll(strings.ToLower(action), "_", "-")
}
