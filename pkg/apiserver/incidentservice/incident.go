package incidentservice

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// ComponentKindNode is the component kind of the impact of a node fault. Any
// other component kind with the scope DEVICE is a device of a node, such as a
// GPU. The service does not support the faults of node groups yet.
const ComponentKindNode = "node"

// byNode groups the incidents of a batch by the node that they impact. An
// incident with no valid node fails the batch. NVSentinel skips such an event.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: byNode
func byNode(incidents []*incidentv1.Incident) (map[string][]*incidentv1.Incident, error) {
	nodes := make(map[string][]*incidentv1.Incident)

	for i, incident := range incidents {
		node, err := nodeOf(incident.GetImpact())
		if err != nil {
			return nil, fmt.Errorf("incident %d: %w", i, err)
		}

		nodes[node] = append(nodes[node], incident)
	}

	return nodes, nil
}

// nodeOf returns the node of an impact. The impact of a node fault has the
// component kind node, and the node name as identifier. [deviceNodeOf] gives
// the node of each other impact.
func nodeOf(impact *incidentv1.Impact) (string, error) {
	if !isNodeImpact(impact) {
		return deviceNodeOf(impact)
	}

	node := identifier(impact)
	if node == "" {
		return "", errors.New("the impact does not name the node: set its identifier to the node name")
	}

	if errs := validation.IsDNS1123Subdomain(node); len(errs) > 0 {
		return "", fmt.Errorf("the identifier of the impact, %q, is not a node name: %s",
			node, strings.Join(errs, ", "))
	}

	if impact.GetNode() != "" && impact.GetNode() != node {
		return "", fmt.Errorf("the impact names the node %q as identifier, but %q as node", node, impact.GetNode())
	}

	return node, nil
}

// deviceNodeOf returns the node of the impact of a device fault: the node that
// has the device. The impact has the scope DEVICE, the kind of the device as
// component kind, and the ID of the device as identifier.
func deviceNodeOf(impact *incidentv1.Impact) (string, error) {
	if impact.GetScope() != incidentv1.ScopeType_DEVICE {
		return "", fmt.Errorf("the impact has the scope %s and component kind %q, but only node and device faults "+
			"are supported: set the component kind to %q, or the scope to DEVICE", impact.GetScope(),
			impact.GetComponentKind(), ComponentKindNode)
	}

	if impact.GetComponentKind() == "" {
		return "", errors.New("the impact of a device fault has no component kind: set it to the kind of the " +
			"device, such as GPU")
	}

	if identifier(impact) == "" {
		return "", errors.New("the impact of a device fault does not name the device: set its identifier to the " +
			"ID of the device")
	}

	node := impact.GetNode()
	if node == "" {
		return "", fmt.Errorf("the impact of the device fault %s %s does not name the node that has the device: "+
			"set its node", impact.GetComponentKind(), identifier(impact))
	}

	if errs := validation.IsDNS1123Subdomain(node); len(errs) > 0 {
		return "", fmt.Errorf("the node of the impact, %q, is not a node name: %s", node, strings.Join(errs, ", "))
	}

	return node, nil
}

// isNodeImpact reports whether the component kind of the impact is node, in
// any letter case.
func isNodeImpact(impact *incidentv1.Impact) bool {
	return strings.EqualFold(impact.GetComponentKind(), ComponentKindNode)
}

// selectorOf returns the selector of the impacted entity: the node, or the
// device of the node.
func selectorOf(impact *incidentv1.Impact, node string) v1alpha1.EntitySelector {
	if isNodeImpact(impact) {
		return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
	}

	return v1alpha1.EntitySelector{Kind: impact.GetComponentKind(), Match: identifier(impact)}
}

// identifier returns the identifier of an impact, whichever field of the oneof
// holds it.
func identifier(impact *incidentv1.Impact) string {
	switch id := impact.GetIdentifier().(type) {
	case *incidentv1.Impact_Id:
		return id.Id
	case *incidentv1.Impact_Name:
		return id.Name
	case *incidentv1.Impact_Label:
		return id.Label
	default:
		return ""
	}
}

// apply applies the incidents of a node to the spec of its Incident, in order,
// and reports whether the spec changed.
func apply(spec *v1alpha1.IncidentSpec, node string, incidents []*incidentv1.Incident) bool {
	before := spec.DeepCopy()

	for _, incident := range incidents {
		selector := selectorOf(incident.GetImpact(), node)

		if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
			resolve(spec, selector, incident.GetReason(), "")
		} else {
			open(spec, selector, incident)
		}
	}

	return !equality.Semantic.DeepEqual(before, spec)
}

// open records a fault of the node: its reason, in the entry of its type. A
// change of severity changes the type of the fault. Then the reason moves from
// the entry of the old type, so that each fault is in one entry.
func open(spec *v1alpha1.IncidentSpec, selector v1alpha1.EntitySelector, incident *incidentv1.Incident) {
	reason := incident.GetReason()
	incidentType := typeOf(incident)

	if reason != "" {
		resolve(spec, selector, reason, incidentType)
	}

	entry := entryOf(spec, incidentType)
	entry.Status = metav1.ConditionTrue
	entry.Message = fmt.Sprintf("%s reported %s", incident.GetAgent(), reason)

	impact := impactOf(entry, selector)
	if ladder := incident.GetRecoveryLadder(); len(ladder) > 0 {
		impact.RecoveryLadder = recoveryLadder(ladder)
	}

	if reason != "" && !slices.Contains(impact.Reasons, reason) {
		impact.Reasons = append(impact.Reasons, reason)
	}
}

// typeOf returns the type of the entry of a fault. The status `WARNING`
// degrades the entity, and each other status fails it. The type follows the
// scope of the recovery. A node fault is of the node. A device fault is of the
// device, or of the node when the first step of its recovery ladder acts on
// the full node. An example of such a step is a reboot for a GPU that fell off
// the bus.
func typeOf(incident *incidentv1.Incident) v1alpha1.IncidentType {
	degraded := incident.GetStatus() == incidentv1.IncidentStatus_WARNING

	deviceScope := !isNodeImpact(incident.GetImpact())
	if ladder := incident.GetRecoveryLadder(); deviceScope && len(ladder) > 0 {
		deviceScope = ladder[0].GetScope() == incidentv1.ScopeType_DEVICE
	}

	switch {
	case deviceScope && degraded:
		return v1alpha1.IncidentTypeDeviceDegraded
	case deviceScope:
		return v1alpha1.IncidentTypeDeviceFailed
	case degraded:
		return v1alpha1.IncidentTypeNodeDegraded
	default:
		return v1alpha1.IncidentTypeNodeFailed
	}
}

// entryOf returns the entry of spec of the given type, and adds it when spec has
// none.
func entryOf(spec *v1alpha1.IncidentSpec, incidentType v1alpha1.IncidentType) *v1alpha1.IncidentEntry {
	for i := range spec.Incidents {
		if spec.Incidents[i].Type == incidentType {
			return &spec.Incidents[i]
		}
	}

	spec.Incidents = append(spec.Incidents, v1alpha1.IncidentEntry{Type: incidentType})

	return &spec.Incidents[len(spec.Incidents)-1]
}

// impactOf returns the impact of an entry on the selected entity, and adds it
// when the entry has none.
func impactOf(entry *v1alpha1.IncidentEntry, selector v1alpha1.EntitySelector) *v1alpha1.Impact {
	for i := range entry.Impact {
		if entry.Impact[i].Selector == selector {
			return &entry.Impact[i]
		}
	}

	entry.Impact = append(entry.Impact, v1alpha1.Impact{Selector: selector})

	return &entry.Impact[len(entry.Impact)-1]
}

// resolve removes reason from the impact on the selected entity, in each entry
// of spec except the entry of type skip. An empty reason removes the full
// impact. resolve also removes each impact with no reason left. An entry with
// no impact left gets the status False and the message Resolved.
func resolve(spec *v1alpha1.IncidentSpec, selector v1alpha1.EntitySelector, reason string, skip v1alpha1.IncidentType) {
	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		if entry.Type == skip {
			continue
		}

		removed := false
		kept := entry.Impact[:0]

		for _, impact := range entry.Impact {
			if impact.Selector == selector {
				if reason == "" {
					removed = true
					continue
				}

				if j := slices.Index(impact.Reasons, reason); j >= 0 {
					impact.Reasons = slices.Delete(impact.Reasons, j, j+1)
					removed = true

					if len(impact.Reasons) == 0 {
						continue
					}
				}
			}

			kept = append(kept, impact)
		}

		entry.Impact = kept

		if removed && len(entry.Impact) == 0 {
			entry.Status = metav1.ConditionFalse
			entry.Message = "Resolved"
		}
	}
}

// recoveryLadder converts the recovery steps of an incident.
func recoveryLadder(steps []*incidentv1.RecoveryStep) []v1alpha1.RecoveryStep {
	ladder := make([]v1alpha1.RecoveryStep, 0, len(steps))

	for _, step := range steps {
		ladder = append(ladder, v1alpha1.RecoveryStep{
			Scope:  v1alpha1.ScopeType(step.GetScope().String()),
			Action: step.GetSuggestedAction(),
		})
	}

	return ladder
}

// summary describes the entries of spec for the logs, for example
// NodeFailed=True(1).
func summary(spec *v1alpha1.IncidentSpec) []string {
	entries := make([]string, 0, len(spec.Incidents))

	for _, entry := range spec.Incidents {
		entries = append(entries, fmt.Sprintf("%s=%s(%d)", entry.Type, entry.Status, len(entry.Impact)))
	}

	return entries
}
