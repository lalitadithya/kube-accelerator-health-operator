package incidentservice

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// ComponentKindNode is the component kind of the impact of a node fault.
const ComponentKindNode = "node"

// byNode groups the incidents of a batch by node, or fails for an incident with no valid node, no action or no agent.
// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: byNode
func byNode(incidents []*incidentv1.Incident) (map[string][]*incidentv1.Incident, error) {
	nodes := make(map[string][]*incidentv1.Incident)

	for i, incident := range incidents {
		node, err := nodeOf(incident.GetImpact())
		if err != nil {
			return nil, fmt.Errorf("incident %d: %w", i, err)
		}

		if err := checkLadder(incident); err != nil {
			return nil, fmt.Errorf("incident %d: %w", i, err)
		}

		if incident.GetAgent() == "" {
			return nil, fmt.Errorf("incident %d: %w", i, errNoAgent)
		}

		nodes[node] = append(nodes[node], incident)
	}

	return nodes, nil
}

// errNoAgent is the error of an incident with no agent: the agent owns the impact of the incident.
var errNoAgent = errors.New("the incident has no agent: set the agent to the name of the reporter")

// errNoAction is the error of a CRITICAL or WARNING incident with no recovery step that has an action.
var errNoAction = errors.New("a CRITICAL or WARNING incident needs a recovery step with an action: report an " +
	"incident that needs no remediation as INFO, or turn the remediation off in the policy")

// checkLadder returns errNoAction for a CRITICAL or WARNING incident with no recovery step that has an action.
func checkLadder(incident *incidentv1.Incident) error {
	switch incident.GetStatus() {
	case incidentv1.IncidentStatus_CRITICAL, incidentv1.IncidentStatus_WARNING:
	case incidentv1.IncidentStatus_RESOLVED, incidentv1.IncidentStatus_INFO:
		return nil
	}

	if slices.ContainsFunc(incident.GetRecoveryLadder(), func(step *incidentv1.RecoveryStep) bool {
		return step.GetSuggestedAction() != ""
	}) {
		return nil
	}

	return errNoAction
}

// nodeOf returns the node of an impact: the identifier of a node fault, or the node of a device fault.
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

// deviceNodeOf returns the node of the impact of a device fault: the node that has the device.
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

// isNodeImpact reports whether the component kind of the impact is node, in any letter case.
func isNodeImpact(impact *incidentv1.Impact) bool {
	return strings.EqualFold(impact.GetComponentKind(), ComponentKindNode)
}

// selectorOf returns the selector of the impacted entity: the node, or the device of the node.
func selectorOf(impact *incidentv1.Impact, node string) v1alpha1.EntitySelector {
	if isNodeImpact(impact) {
		return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
	}

	return v1alpha1.EntitySelector{Kind: impact.GetComponentKind(), Match: identifier(impact)}
}

// identifier returns the identifier of an impact, from the field of the oneof that holds it.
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

// apply applies the incidents of one call of a node: the RESOLVED reports first, then the others, each in order.
func apply(spec *v1alpha1.IncidentSpec, node string, incidents []*incidentv1.Incident) bool {
	before := spec.DeepCopy()

	for _, incident := range incidents {
		if incident.GetStatus() == incidentv1.IncidentStatus_RESOLVED {
			resolve(spec, node, incident, incidents)
		}
	}

	for _, incident := range incidents {
		if incident.GetStatus() != incidentv1.IncidentStatus_RESOLVED {
			open(spec, node, incident)
		}
	}

	return !equality.Semantic.DeepEqual(before, spec)
}

// open records a fault in the entry of its type: it opens its impact again, or resolves it for a new ladder and adds.
func open(spec *v1alpha1.IncidentSpec, node string, incident *incidentv1.Incident) {
	entry := entryOf(spec, typeOf(incident), node)
	entity := entityOf(incident, entry.Type, node)
	ladder := convert.RecoveryLadder(incident.GetRecoveryLadder())

	for i := len(entry.Impact) - 1; i >= 0; i-- {
		impact := &entry.Impact[i]
		if !sameFault(impact, entity, incident) {
			continue
		}

		if equality.Semantic.DeepEqual(impact.RecoveryLadder, ladder) {
			impact.Resolved = false

			return
		}

		impact.Resolved = true

		break
	}

	entry.Impact = append(entry.Impact, v1alpha1.Impact{Entity: entity, RecoveryLadder: ladder,
		Reason: incident.GetReason(), Agent: incident.GetAgent()})
}

// resolve resolves the impacts of a RESOLVED incident; an impact of a node entry only when call has no open incident.
func resolve(spec *v1alpha1.IncidentSpec, node string, incident *incidentv1.Incident, call []*incidentv1.Incident) {
	stillOpen := slices.ContainsFunc(call, func(other *incidentv1.Incident) bool {
		status := other.GetStatus()

		return (status == incidentv1.IncidentStatus_CRITICAL || status == incidentv1.IncidentStatus_WARNING) &&
			other.GetReason() == incident.GetReason() && other.GetAgent() == incident.GetAgent()
	})

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]

		entity := entityOf(incident, entry.Type, node)
		if entity == nil && stillOpen {
			continue
		}

		for j := range entry.Impact {
			if impact := &entry.Impact[j]; sameFault(impact, entity, incident) {
				impact.Resolved = true
			}
		}
	}
}

// sameFault reports whether impact is the fault of the incident: the same entity, reason and agent.
func sameFault(impact *v1alpha1.Impact, entity *v1alpha1.EntitySelector, incident *incidentv1.Incident) bool {
	return impact.Reason == incident.GetReason() && impact.Agent == incident.GetAgent() &&
		equality.Semantic.DeepEqual(impact.Entity, entity)
}

// entityOf returns the entity of the impact of the incident in an entry of the type: the device, or none for a node.
func entityOf(incident *incidentv1.Incident, entryType v1alpha1.IncidentType, node string) *v1alpha1.EntitySelector {
	if entryType != v1alpha1.IncidentTypeDeviceFailed && entryType != v1alpha1.IncidentTypeDeviceDegraded {
		return nil
	}

	entity := selectorOf(incident.GetImpact(), node)

	return &entity
}

// typeOf returns the type of the entry of a fault, from its status and the scope of its first recovery step.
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

// entryOf returns the entry of spec of the type, and appends it when spec has none: a node entry selects the node.
func entryOf(spec *v1alpha1.IncidentSpec, incidentType v1alpha1.IncidentType, node string) *v1alpha1.IncidentEntry {
	for i := range spec.Incidents {
		if spec.Incidents[i].Type == incidentType {
			return &spec.Incidents[i]
		}
	}

	entry := v1alpha1.IncidentEntry{Type: incidentType}
	if incidentType != v1alpha1.IncidentTypeDeviceFailed && incidentType != v1alpha1.IncidentTypeDeviceDegraded {
		entry.Selector = &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}
	}

	spec.Incidents = append(spec.Incidents, entry)

	return &spec.Incidents[len(spec.Incidents)-1]
}

// summary describes the entries of spec for the logs: the open and all impacts, for example NodeFailed=1/2.
func summary(spec *v1alpha1.IncidentSpec) []string {
	entries := make([]string, 0, len(spec.Incidents))

	for _, entry := range spec.Incidents {
		open := 0

		for _, impact := range entry.Impact {
			if !impact.Resolved {
				open++
			}
		}

		entries = append(entries, fmt.Sprintf("%s=%d/%d", entry.Type, open, len(entry.Impact)))
	}

	return entries
}
