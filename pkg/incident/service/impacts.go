package service

import (
	"context"
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// deviceTypes are the entries of the device failures, whose impacts name their devices.
var deviceTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded}

// nodeTypes are the entries of the node failures, whose impacts of an agent have no entity.
var nodeTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded}

// RequestImpacts returns the keys of the impacts of a call that the validation accepted, in order and with no repeat.
func (s *IncidentService) RequestImpacts(ctx context.Context, req any) []string {
	call, _ := req.(*incidentv1.Incidents)
	caller := grpcauth.CallerFromContext(ctx)

	var keys []string

	for _, incident := range call.GetIncidents() {
		if incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun() {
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
func (s *IncidentService) impactKey(node string, selector v1alpha1.EntitySelector, reason, agent string) string {
	return node + "/" + selector.Kind + "/" + selector.Match + "/" + reason + "/" + agent
}

// changedImpacts returns the keys of the impacts of the call whose own impact of the agent opened or ended.
func (s *IncidentService) changedImpacts(original, merged *v1alpha1.Incident, agent string,
	incidents []*incidentv1.Incident) []string {
	node := v1alpha1.NodeName(&original.Spec)

	var keys []string

	for _, incident := range incidents {
		if incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun() {
			continue
		}

		for _, reported := range incident.GetImpact() {
			entity := convert.Entity(node, reported)
			key := s.impactKey(node, entity, incident.GetReason(), agent)
			own, entries := s.ownImpact(original, agent, incident, entity)

			changed := s.openIn(original, own, entries...) != s.openIn(merged, own, entries...)
			if changed && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// ownImpact returns the impact of the agent for an entity of incident, and its entries, as the merge and resolves do.
func (s *IncidentService) ownImpact(original *v1alpha1.Incident, agent string, incident *incidentv1.Incident,
	entity v1alpha1.EntitySelector) (v1alpha1.Impact, []v1alpha1.IncidentType) {
	if incident.GetStatus() != incidentv1.IncidentStatus_RESOLVED {
		entryType, impact := s.impactOf(agent, incident, entity)

		return impact, []v1alpha1.IncidentType{entryType}
	}

	impact := v1alpha1.Impact{Entity: s.deviceEntity(entity), Reason: incident.GetReason(), Agent: agent}
	if impact.Entity != "" && s.openIn(original, impact, deviceTypes...) {
		return impact, deviceTypes
	}

	return v1alpha1.Impact{Reason: incident.GetReason(), Agent: agent}, nodeTypes
}
