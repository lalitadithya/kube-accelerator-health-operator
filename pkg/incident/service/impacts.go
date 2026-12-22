package service

import (
	"context"
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// RequestImpacts returns the keys of the impacts of a call that the validation accepted, in order and with no repeat.
func (s *IncidentService) RequestImpacts(ctx context.Context, req any) []string {
	call, _ := req.(*incidentv1.Incidents)
	node := grpcauth.CallerFromContext(ctx).Node

	var keys []string

	for _, incident := range call.GetIncidents() {
		if incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun() {
			continue
		}

		for _, impact := range incident.GetImpact() {
			if key := s.impactKey(node, convert.Entity(node, impact)); !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// impactKey returns the key of an impact of a node: the node, and the kind and the name or ID of the entity.
func (s *IncidentService) impactKey(node string, selector v1alpha1.EntitySelector) string {
	return node + "/" + selector.Kind + "/" + selector.Match
}

// changedImpacts returns the keys of the impacts of the incidents of the call whose fault opened or ended.
func (s *IncidentService) changedImpacts(before, after *v1alpha1.IncidentSpec, agent string,
	incidents []*incidentv1.Incident) []string {
	node := v1alpha1.NodeName(before)

	var keys []string

	for _, incident := range incidents {
		if incident.GetStatus() == incidentv1.IncidentStatus_INFO || incident.GetDryRun() {
			continue
		}

		for _, impact := range incident.GetImpact() {
			entity := convert.Entity(node, impact)
			key := s.impactKey(node, entity)

			changed := s.faultOpen(before, agent, incident, entity) != s.faultOpen(after, agent, incident, entity)
			if changed && !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys
}

// isOpen reports whether an open impact of spec names the entity: as its entity, or as the selector of its entry.
func (s *IncidentService) isOpen(spec *v1alpha1.IncidentSpec, selector v1alpha1.EntitySelector) bool {
	for _, entry := range spec.Incidents {
		for _, impact := range entry.Impact {
			if entity, ok := v1alpha1.ImpactEntity(&entry, &impact); ok && entity == selector && !impact.Resolved {
				return true
			}
		}
	}

	return false
}

// faultOpen reports whether spec holds the fault of the entity open: on the entity, or by reason in a node entry.
func (s *IncidentService) faultOpen(spec *v1alpha1.IncidentSpec, agent string, incident *incidentv1.Incident,
	entity v1alpha1.EntitySelector) bool {
	if s.isOpen(spec, entity) {
		return true
	}

	return entity.Kind != v1alpha1.EntityKindNode && slices.ContainsFunc(spec.Incidents,
		func(entry v1alpha1.IncidentEntry) bool {
			return !s.deviceEntry(entry.Type) && slices.ContainsFunc(entry.Impact, func(impact v1alpha1.Impact) bool {
				return impact.Agent == agent && impact.Reason == incident.GetReason() && !impact.Resolved
			})
		})
}
