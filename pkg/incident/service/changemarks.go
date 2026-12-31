package service

import (
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// changeMarks are the keys of the impacts of the agent of a call that its merge changed, by the type of their entry.
type changeMarks map[incidentv1alpha1.IncidentType][]incidentv1alpha1.Impact

// mark keeps the key of an impact of the entry type that the merge changed.
func (m changeMarks) mark(entryType incidentv1alpha1.IncidentType, impact *incidentv1alpha1.Impact) {
	if impactIndex(m[entryType], impact) < 0 {
		m[entryType] = append(m[entryType], *impact)
	}
}

// unmark drops the key of an impact of the entry type that a revert gave back its live value.
func (m changeMarks) unmark(entryType incidentv1alpha1.IncidentType, impact *incidentv1alpha1.Impact) {
	if marked := impactIndex(m[entryType], impact); marked >= 0 {
		m[entryType] = slices.Delete(m[entryType], marked, marked+1)
	}
}

// applies returns an entry with all the impacts of the agent in merged for each marked entity of each entry type.
func (m changeMarks) applies(agent string, merged *incidentv1alpha1.Incident) []incidentv1alpha1.IncidentEntry {
	var applies []incidentv1alpha1.IncidentEntry

	for _, entry := range merged.Spec.Incidents {
		var entities []string

		for _, marked := range m[entry.Type] {
			if !slices.Contains(entities, marked.Entity) {
				entities = append(entities, marked.Entity)
			}
		}

		for _, entity := range entities {
			apply := incidentv1alpha1.IncidentEntry{Type: entry.Type}

			for _, impact := range entry.Impact {
				if impact.Agent == agent && impact.Entity == entity {
					apply.Impact = append(apply.Impact, impact)
				}
			}

			applies = append(applies, apply)
		}
	}

	return applies
}
