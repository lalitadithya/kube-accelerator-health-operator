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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// invalidChars matches each character that the strictest rules of the names of Kubernetes do not allow.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: invalidChars
	invalidChars = regexp.MustCompile(`[^a-z0-9-]`)
	// repeatedDashes matches two or more dashes in a row.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: repeatedDashes
	repeatedDashes = regexp.MustCompile(`-{2,}`)
)

// The name of the gang ConfigMap, its data keys, and the values that a check gets.
const (
	// ConfigMapPrefix is the prefix of the name of each gang ConfigMap.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: ConfigMapPrefix
	ConfigMapPrefix = "preflight-"

	// DataKeyExpectedCount is the data key of the size of the gang: 0 until the preflight controller writes it.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyExpectedCount
	DataKeyExpectedCount = "expected_count"

	// DataKeyMasterAddr is the data key of the IP of the pod of rank 0.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyMasterAddr
	DataKeyMasterAddr = "master_addr"

	// DataKeyMasterPort is the data key of MasterPort.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyMasterPort
	DataKeyMasterPort = "master_port"

	// DataKeyPeers is the data key of the peers: a line podName;podIP;rank;checkNames for each, in the order of the names.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyPeers
	DataKeyPeers = "peers"

	// DataKeyGangID is the data key of the ID of the gang.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DataKeyGangID
	DataKeyGangID = "gang_id"

	// MasterPort is the port of the bootstrap of PyTorch distributed on the pod of rank 0.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: DefaultMasterPort
	MasterPort = 29500

	// ConfigMapMountPath is the path of the gang ConfigMap in each check, and the value of GANG_CONFIG_DIR.
	// NVSentinel: preflight/pkg/config/config.go: GangCoordinationConfig.setDefaults
	ConfigMapMountPath = "/etc/preflight"

	// MaxLength is the longest name of a Kubernetes object or label value.
	// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: MaxLength
	MaxLength = 63
)

// truncateWithHash truncates s to maxLen, with the first 8 hexadecimal characters of the hash of original at its end.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: truncateWithHash
func truncateWithHash(s, original string, maxLen int) string {
	hash := sha256.Sum256([]byte(original))
	hashSuffix := hex.EncodeToString(hash[:])[:8]

	truncateAt := int(math.Min(float64(maxLen-1-8), float64(len(s))))
	truncated := strings.TrimRight(s[:truncateAt], "-")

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

// NewConfigMap returns the gang ConfigMap of gangID in namespace at admission: the size 0 and no peer, with owner.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.createConfigMap
func NewConfigMap(namespace, gangID string, owner *metav1.OwnerReference) *corev1.ConfigMap {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName(gangID),
			Namespace: namespace,
			Labels:    map[string]string{v1alpha1.PreflightLabel: "true"},
		},
		Data: Data(gangID, 0, nil),
	}

	if owner != nil {
		configMap.OwnerReferences = []metav1.OwnerReference{*owner}
	}

	return configMap
}

// Data returns the data of the gang ConfigMap of gangID: its size, and its peers with their ranks in name order.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.createConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.addPeerToConfigMap
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.updateMasterAddr
func Data(gangID string, expectedCount int, peers []*corev1.Pod) map[string]string {
	sorted := slices.SortedFunc(slices.Values(peers), func(a, b *corev1.Pod) int { return cmp.Compare(a.Name, b.Name) })

	lines := make([]string, 0, len(sorted))
	for _, p := range sorted {
		lines = append(lines, fmt.Sprintf("%s;%s;%d;%s", p.Name, p.Status.PodIP, len(lines),
			p.Annotations[v1alpha1.PreflightChecksAnnotation]))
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
