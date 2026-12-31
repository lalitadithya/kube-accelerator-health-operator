package service

import (
	"context"
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// deviceTypes are the types of the device entries, whose impacts name their devices.
var deviceTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeDeviceFailed,
	incidentv1alpha1.IncidentTypeDeviceDegraded,
}

// nodeTypes are the types of the node entries, whose impacts of an agent have no entity.
var nodeTypes = []incidentv1alpha1.IncidentType{
	incidentv1alpha1.IncidentTypeNodeFailed,
	incidentv1alpha1.IncidentTypeNodeDegraded,
}

// RequestImpacts returns the keys of the impacts of a call that the validation accepted, in order and with no repeat.
func (s *IncidentService) RequestImpacts(ctx context.Context, req any) []string {
	call, _ := req.(*incidentv1.Incidents)
	caller := authn.CallerFromContext(ctx)

	var keys []string

	for _, incident := range call.GetIncidents() {
		infoOrDryRun := incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun()
		if infoOrDryRun {
			continue
		}

		for _, impact := range incident.GetImpact() {
			key := s.impactKey(caller.Node, convert.Entity(caller.Node, impact), incident.GetReason(), caller.Agent)
			if !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// impactKey returns the key of an impact: the node, the kind and name or ID of the entity, the reason and the agent.
func (s *IncidentService) impactKey(
	nodeName string,
	selector incidentv1alpha1.EntitySelector,
	reason string,
	agent string,
) string {
	return nodeName + "/" + selector.Kind + "/" + selector.Match + "/" + reason + "/" + agent
}

// changedImpacts returns the keys of the impacts of the call whose own impact of the agent changed its resolved state.
func (s *IncidentService) changedImpacts(
	original *incidentv1alpha1.Incident,
	merged *incidentv1alpha1.Incident,
	agent string,
	incidents []*incidentv1.Incident,
) []string {
	nodeName := original.Spec.NodeMeta.Name

	var keys []string

	for _, incident := range incidents {
		infoOrDryRun := incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun()
		if infoOrDryRun {
			continue
		}

		for _, reported := range incident.GetImpact() {
			entity := convert.Entity(nodeName, reported)
			key := s.impactKey(nodeName, entity, incident.GetReason(), agent)
			own, ownTypes := s.ownImpact(original, agent, incident, entity)

			changed := s.unresolvedIn(original, own, ownTypes...) != s.unresolvedIn(merged, own, ownTypes...)
			if changed && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// ownImpact returns the impact of the agent for an entity of incident, and its entries, for each status but INFO.
func (s *IncidentService) ownImpact(
	original *incidentv1alpha1.Incident,
	agent string,
	incident *incidentv1.Incident,
	entity incidentv1alpha1.EntitySelector,
) (incidentv1alpha1.Impact, []incidentv1alpha1.IncidentType) {
	if incident.GetStatus() != incidentv1.IncidentStatus_RESOLVED {
		entryType, impact := s.impactOf(agent, incident, entity)

		return impact, []incidentv1alpha1.IncidentType{entryType}
	}

	impact := incidentv1alpha1.Impact{
		Entity: s.deviceEntity(entity),
		Reason: incident.GetReason(),
		Agent:  agent,
	}
	if impact.Entity != "" && s.unresolvedIn(original, impact, deviceTypes...) {
		return impact, deviceTypes
	}

	return incidentv1alpha1.Impact{Reason: incident.GetReason(), Agent: agent}, nodeTypes
}
