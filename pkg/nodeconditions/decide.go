package nodeconditions

// This file is step 2 of a pass: the conditions that the Incident asks for on its Node.

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The reasons of the conditions. A reason follows the status of the failures of the type in the Incident.
const (
	// ReasonFailureOpen is the reason of the status True: a failure of the type is open.
	ReasonFailureOpen = "FailureOpen"
	// ReasonFailureResolved is the reason of the status False: the reporters resolved the failures of the type.
	ReasonFailureResolved = "FailureResolved"
	// ReasonFailureUnknown is the reason of the status Unknown: the state of a failure of the type is not known.
	ReasonFailureUnknown = "FailureUnknown"
)

// MaxMessageLength is the largest message of a condition, in bytes. Each write of a Node goes to each watcher of the
// Nodes, so a condition stays small. It is the default limit of NVSentinel.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector.go: K8sConnectorConfig.MaxNodeConditionMessageLength
const MaxMessageLength = 1024

// The parts of a message.
const (
	// separator separates the impacts in a message.
	separator = "; "
	// cutSuffix ends an impact that the message limit cuts.
	cutSuffix = "..."
)

// conditionTypes are the types of failure of an Incident, in the order of the conditions of an apply. Each is the type
// of one condition of the Node. The API allows no other type, so a reporter cannot set a type of the kubelet, such as
// Ready.
var conditionTypes = []v1alpha1.IncidentType{
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
}

// decision is the decision of a pass: the conditions that the Incident asks for, which step 4 applies to the Node.
type decision struct {
	// node is the name of the Node. An empty name means that the pass writes nothing: the Node is gone, or it has the
	// wanted conditions.
	node string

	// wanted are the conditions that the Incident asks for. A deleted Incident asks for none.
	wanted []corev1.NodeCondition
}

// decide is step 2. It reads the Node from the cache, and builds the conditions of the Incident: one for each type of
// failure. A condition keeps the times of the Node while it does not change, so that an apply never changes only a
// time. When the wanted conditions are the conditions of the controller on the cached Node, the decision writes
// nothing: a difference of a time alone is no difference. The conditions of the controller are empty when its field
// manager owns no condition of the Node. The step changes nothing in the cluster.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: buildConditionEventsMap
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	// Step 1 found the Node. When it is gone since then, its delete event queues the next pass.
	node, err := r.cachedNode(ctx, incident.Name)
	if err != nil || node == nil {
		return decision{}, err
	}

	var current, wanted []corev1.NodeCondition
	if ownsConditions(node) {
		current = ownConditions(node.Status.Conditions)
	}

	if incident.DeletionTimestamp == nil {
		wanted = wantedConditions(incident.Spec.Incidents, ownConditions(node.Status.Conditions),
			metav1.NewTime(r.clock.Now()))
	}

	if sameConditions(current, wanted) {
		return decision{}, nil
	}

	return decision{node: node.Name, wanted: wanted}, nil
}

// wantedConditions returns the condition of each type of failure in entries, in the order of conditionTypes. The
// entries of one type merge: the status is True when one of them is open. now is the time of a change. A condition
// keeps the last transition time of the condition on the Node while its status is the same. It keeps the heartbeat
// time while its status, reason and message are the same.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.processNodeCondition
func wantedConditions(entries []v1alpha1.IncidentEntry, onNode []corev1.NodeCondition,
	now metav1.Time) []corev1.NodeCondition {
	var wanted []corev1.NodeCondition

	for _, conditionType := range conditionTypes {
		entry, found := mergedEntry(entries, conditionType)
		if !found {
			continue
		}

		condition := corev1.NodeCondition{
			Type:               corev1.NodeConditionType(conditionType),
			Status:             corev1.ConditionStatus(entry.Status),
			Reason:             reasonOf(entry.Status),
			Message:            message(entry),
			LastHeartbeatTime:  now,
			LastTransitionTime: now,
		}

		if old := findCondition(onNode, condition.Type); old != nil {
			if old.Status == condition.Status {
				condition.LastTransitionTime = old.LastTransitionTime
			}

			if sameCondition(*old, condition) {
				condition.LastHeartbeatTime = old.LastHeartbeatTime
			}
		}

		wanted = append(wanted, condition)
	}

	return wanted
}

// mergedEntry returns the entries of entries with the given type as one entry, and whether there is one. The incident
// service writes one entry for each type, but someone else can write more. The merged entry takes the most severe
// status of the entries: True, then Unknown, then False. Thus a second entry never hides an open failure. The impacts
// of the entries follow each other.
func mergedEntry(entries []v1alpha1.IncidentEntry, incidentType v1alpha1.IncidentType) (v1alpha1.IncidentEntry, bool) {
	var (
		merged v1alpha1.IncidentEntry
		found  bool
	)

	for _, entry := range entries {
		if entry.Type != incidentType {
			continue
		}

		if !found {
			merged, found = entry, true
			continue
		}

		if severity(entry.Status) > severity(merged.Status) {
			merged.Status = entry.Status
		}

		merged.Impact = slices.Concat(merged.Impact, entry.Impact)
	}

	return merged, found
}

// severity orders the statuses of the failures: True, then Unknown, then False.
func severity(status metav1.ConditionStatus) int {
	switch status {
	case metav1.ConditionTrue:
		return 2
	case metav1.ConditionUnknown:
		return 1
	case metav1.ConditionFalse:
	}

	return 0
}

// reasonOf returns the reason of a condition with the status of the failures.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.updateHealthEventReason
func reasonOf(status metav1.ConditionStatus) string {
	switch status {
	case metav1.ConditionTrue:
		return ReasonFailureOpen
	case metav1.ConditionFalse:
		return ReasonFailureResolved
	case metav1.ConditionUnknown:
	}

	return ReasonFailureUnknown
}

// message returns the message of the condition of entry: each impacted entity, with its reasons and the action of the
// first step of its recovery ladder, such as "GPU gpu-0: XID79 (recovery: COMPONENT_RESET)". An entry with no impact,
// such as a resolved failure, gives its own message. The message has at most MaxMessageLength bytes (see fit).
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.constructHealthEventMessage
func message(entry v1alpha1.IncidentEntry) string {
	if len(entry.Impact) == 0 || entry.Status == metav1.ConditionFalse {
		return fit([]string{entry.Message}, MaxMessageLength)
	}

	parts := make([]string, 0, len(entry.Impact))

	for _, impact := range entry.Impact {
		var b strings.Builder

		b.WriteString(impact.Selector.Kind)

		if impact.Selector.Match != "" {
			b.WriteString(" " + impact.Selector.Match)
		}

		if len(impact.Reasons) > 0 {
			b.WriteString(": " + strings.Join(impact.Reasons, ", "))
		}

		if len(impact.RecoveryLadder) > 0 && impact.RecoveryLadder[0].Action != "" {
			b.WriteString(" (recovery: " + impact.RecoveryLadder[0].Action + ")")
		}

		parts = append(parts, b.String())
	}

	return fit(parts, MaxMessageLength)
}

// fit joins parts with separator into at most limit bytes. When the parts do not fit, it keeps the first parts whole,
// and ends with the number of the other parts, such as "; 3 more in the Incident". A first part that does not fit
// alone ends with cutSuffix, at a rune boundary. Thus each pass gives the same message for the same parts, and an open
// failure always shows its first entity.
// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events.go: K8sConnector.truncateNodeConditionMessage
func fit(parts []string, limit int) string {
	if joined := strings.Join(parts, separator); len(joined) <= limit {
		return joined
	}

	kept, length := 0, 0

	for kept < len(parts) {
		next := length + len(parts[kept])
		if kept > 0 {
			next += len(separator)
		}

		if next+len(more(len(parts)-kept-1)) > limit {
			break
		}

		kept, length = kept+1, next
	}

	if kept > 0 {
		return strings.Join(parts[:kept], separator) + more(len(parts)-kept)
	}

	suffix := cutSuffix + more(len(parts)-1)
	end := max(limit-len(suffix), 0)

	for end > 0 && !utf8.RuneStart(parts[0][end]) {
		end--
	}

	return parts[0][:end] + suffix
}

// more returns the end of a message that leaves out count parts, or "" for none.
func more(count int) string {
	if count == 0 {
		return ""
	}

	return separator + strconv.Itoa(count) + " more in the Incident"
}
