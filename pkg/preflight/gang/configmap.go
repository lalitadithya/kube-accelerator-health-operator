package gang

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// invalidChars matches each character that the strictest rules of the names of Kubernetes do not allow.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: invalidChars
	invalidChars = regexp.MustCompile(`[^a-z0-9-]`)
	// repeatedDashes matches two or more dashes in a row.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: repeatedDashes
	repeatedDashes = regexp.MustCompile(`-{2,}`)
)

// truncateWithHash truncates name to maxLen, and ends it with the first 8 hexadecimal digits of the hash of original.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: truncateWithHash
func truncateWithHash(name, original string, maxLen int) string {
	hash := sha256.Sum256([]byte(original))
	hashSuffix := hex.EncodeToString(hash[:])[:8]

	truncateAt := int(math.Min(float64(maxLen-1-8), float64(len(name))))
	truncated := strings.TrimRight(name[:truncateAt], "-")

	return truncated + "-" + hashSuffix
}

// sanitizeString returns value as a valid name: only [a-z0-9-], at most 63 characters, alphanumeric at both ends.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: sanitizeString
func sanitizeString(value string) string {
	if value == "" {
		return ""
	}

	sanitized := strings.ToLower(value)
	sanitized = invalidChars.ReplaceAllString(sanitized, "-")
	sanitized = repeatedDashes.ReplaceAllString(sanitized, "-")
	sanitized = strings.Trim(sanitized, "-")

	if sanitized == "" {
		hash := sha256.Sum256([]byte(value))

		return hex.EncodeToString(hash[:])[:MaxLength]
	}

	if len(sanitized) <= MaxLength {
		return sanitized
	}

	return truncateWithHash(sanitized, value, MaxLength)
}

// ConfigMapName returns the name of the gang ConfigMap of gangID.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: ConfigMapName
func ConfigMapName(gangID string) string {
	name := sanitizeString(gangID)
	fullName := ConfigMapPrefix + name

	if len(fullName) <= MaxLength {
		return fullName
	}

	return ConfigMapPrefix + truncateWithHash(name, gangID, MaxLength-len(ConfigMapPrefix))
}

// Data returns the data of the gang ConfigMap of gangID: its size, and its peers with their ranks in name order.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.createConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.addPeerToConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.updateMasterAddr
func Data(gangID string, expectedCount int, peers []*corev1.Pod) map[string]string {
	sorted := slices.SortedFunc(slices.Values(peers), func(left, right *corev1.Pod) int {
		return cmp.Compare(left.Name, right.Name)
	})

	lines := make([]string, 0, len(sorted))
	for _, p := range sorted {
		lines = append(lines, fmt.Sprintf(
			"%s;%s;%d;%s",
			p.Name,
			p.Status.PodIP,
			len(lines),
			p.Annotations[incidentv1alpha1.PreflightChecksAnnotation],
		))
	}

	masterAddr := ""
	if len(sorted) > 0 {
		masterAddr = sorted[0].Status.PodIP
	}

	return map[string]string{
		DataKeyExpectedCount: strconv.Itoa(expectedCount),
		DataKeyMasterPort:    strconv.Itoa(MasterPort),
		DataKeyPeers:         strings.Join(lines, "\n"),
		DataKeyMasterAddr:    masterAddr,
		DataKeyGangID:        gangID,
	}
}
