package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// hashLength is the number of hex digits of the hash of an entity in a request name.
const hashLength = 8

// RemediationRequestName returns the name <hash>-<index>-<action> of the RemediationRequest of impact index on entity.
// NVSentinel: fault-remediation/pkg/remediation/remediation.go: FaultRemediationClient.RequestName
func RemediationRequestName(node string, entity v1alpha1.EntitySelector, index int, action string) string {
	return ValidationRequestName(node, entity, index) + "-" + dnsAction(action)
}

// ValidationRequestName returns the name <hash>-<index> of the ValidationRequest of impact index on entity of node.
func ValidationRequestName(node string, entity v1alpha1.EntitySelector, index int) string {
	sum := sha256.Sum256([]byte(node + "/" + entity.Kind + "/" + entity.Match))

	return fmt.Sprintf("%s-%d", hex.EncodeToString(sum[:])[:hashLength], index)
}

// dnsAction returns action in the form of a DNS name: lower case, with a hyphen in place of each underscore.
func dnsAction(action string) string {
	return strings.ReplaceAll(strings.ToLower(action), "_", "-")
}
