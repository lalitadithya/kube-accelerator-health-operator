package drainrequests

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RequestName returns the name drain-<node> of the one DrainRequest of the node, which each drain plan uses in turn.
func RequestName(nodeName string) string {
	return "drain-" + nodeName
}

// planHash returns the hash of the type, the revision and the devices of plan, the value of DrainPlanAnnotation.
func planHash(plan *incidentv1alpha1.DrainPlan) string {
	scope := string(plan.Type) + "/" + strconv.FormatInt(int64(plan.Revision), 10)
	for _, device := range plan.Devices {
		scope += "/" + device.Kind + "/" + device.Match
	}

	sum := sha256.Sum256([]byte(scope))

	return hex.EncodeToString(sum[:])[:hashLength]
}
