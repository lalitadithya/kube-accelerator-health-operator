package incidentservice

import (
	"maps"
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// RequestNodes returns the nodes of a batch in order, none for another request, or the error of Report.
func RequestNodes(req any) ([]string, error) {
	batch, ok := req.(*incidentv1.Incidents)
	if !ok {
		return nil, nil
	}

	nodes, err := byNode(batch.GetIncidents())
	if err != nil {
		return nil, err
	}

	return slices.Sorted(maps.Keys(nodes)), nil
}

// RequestImpacts returns the keys of the impacts of a batch, in order and with no repeat, or the error of Report.
func RequestImpacts(req any) ([]string, error) {
	batch, ok := req.(*incidentv1.Incidents)
	if !ok {
		return nil, nil
	}

	nodes, err := byNode(batch.GetIncidents())
	if err != nil {
		return nil, err
	}

	var keys []string

	for _, node := range slices.Sorted(maps.Keys(nodes)) {
		for _, incident := range nodes[node] {
			if key := impactKey(node, selectorOf(incident.GetImpact(), node)); !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}

	return keys, nil
}

// impactKey returns the key of an impact of a node: the node, and the kind and the name or ID of the entity.
func impactKey(node string, selector v1alpha1.EntitySelector) string {
	return node + "/" + selector.Kind + "/" + selector.Match
}

// isOpen reports whether an open impact of spec names the entity: as its entity, or as the selector of its entry.
func isOpen(spec *v1alpha1.IncidentSpec, selector v1alpha1.EntitySelector) bool {
	for _, entry := range spec.Incidents {
		for _, impact := range entry.Impact {
			entity := impact.Entity
			if entity == nil {
				entity = entry.Selector
			}

			if !impact.Resolved && entity != nil && *entity == selector {
				return true
			}
		}
	}

	return false
}

// changedImpacts returns the keys of the impacts of the incidents whose state changed from before to after.
func changedImpacts(before, after *v1alpha1.IncidentSpec, node string, incidents []*incidentv1.Incident) []string {
	var keys []string

	for _, incident := range incidents {
		selector := selectorOf(incident.GetImpact(), node)

		key := impactKey(node, selector)
		if !slices.Contains(keys, key) && isOpen(before, selector) != isOpen(after, selector) {
			keys = append(keys, key)
		}
	}

	return keys
}
