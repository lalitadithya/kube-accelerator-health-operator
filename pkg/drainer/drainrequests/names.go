package drainrequests

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// RequestName returns the name drain-<node>-<hash> of the DrainRequest of plan, from the Incident UID and plan.
// NVSentinel: node-drainer/pkg/customdrain/types.go: GenerateCRName
func RequestName(incident *incidentv1alpha1.Incident, plan *incidentv1alpha1.DrainPlan) string {
	scope := string(incident.UID) + "/" + string(plan.Type) + "/" + strconv.FormatInt(int64(plan.Revision), 10)
	for _, device := range plan.Devices {
		scope += "/" + device.Kind + "/" + device.Match
	}

	sum := sha256.Sum256([]byte(scope))

	return fmt.Sprintf("drain-%s-%s", incident.Spec.NodeMeta.Name, hex.EncodeToString(sum[:])[:hashLength])
}
