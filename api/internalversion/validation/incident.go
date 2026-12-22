package validation

import (
	"cmp"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// MaxIncidentEntries is the most entries of an Incident: one for each type of failure.
const MaxIncidentEntries = 6

// The writers of the spec of an Incident.
const (
	// APIServer is the API server: its incident service writes the failures, and keeps responsePaused.
	APIServer Writer = "APIServer"
	// User is each other identity, which changes only responsePaused.
	User Writer = "User"
	// IncidentController is the incident controller, which writes the copies and resolves the impacts with tests.
	IncidentController Writer = "IncidentController"
)

// The types of the entries of an Incident, by the entity of the failure.
var (
	// incidentTypes are the types of the entries of an Incident.
	incidentTypes = []string{string(v1alpha1.IncidentTypeDeviceFailed), string(v1alpha1.IncidentTypeDeviceDegraded),
		string(v1alpha1.IncidentTypeNodeFailed), string(v1alpha1.IncidentTypeNodeDegraded),
		string(v1alpha1.IncidentTypeNodeGroupFailed), string(v1alpha1.IncidentTypeNodeGroupDegraded)}
	// deviceTypes are the types of the entries of a device failure.
	deviceTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded}
	// nodeGroupTypes are the types of the entries of a node-group failure.
	nodeGroupTypes = []v1alpha1.IncidentType{v1alpha1.IncidentTypeNodeGroupFailed,
		v1alpha1.IncidentTypeNodeGroupDegraded}
)

// Writer is the writer of the spec of an Incident, as the identity of the request shows it.
type Writer string

// ValidateIncidentSpec checks a write of the spec of an Incident by writer; old is nil for a create.
func ValidateIncidentSpec(spec, old *v1alpha1.IncidentSpec, writer Writer, incidentController string) field.ErrorList {
	path := field.NewPath("spec")

	switch writer {
	case APIServer:
		return validateIngest(spec, old, path, incidentController)
	case IncidentController:
		return validateIncidentController(spec, old, path, incidentController)
	case User:
	}

	if old == nil {
		return field.ErrorList{field.Forbidden(path, "only the API server creates an Incident")}
	}

	expected := old.DeepCopy()
	expected.ResponsePaused = spec.ResponsePaused

	if !equality.Semantic.DeepEqual(spec, expected) {
		return field.ErrorList{field.Forbidden(path, "a user changes only responsePaused")}
	}

	return nil
}

// validateIngest checks a write of the API server: the entries, the node, no change of responsePaused, a list grows.
func validateIngest(spec, old *v1alpha1.IncidentSpec, path *field.Path, incidentController string) field.ErrorList {
	previous := old
	if previous == nil {
		previous = &v1alpha1.IncidentSpec{}
	}

	allErrs := validateEntries(spec.Incidents, path.Child("incidents"), incidentController)
	allErrs = append(allErrs, validateNodeMeta(spec.NodeMeta, previous.NodeMeta, path.Child("nodeMeta"))...)

	if spec.ResponsePaused != previous.ResponsePaused {
		allErrs = append(allErrs, field.Forbidden(path.Child("responsePaused"), "only a user changes it"))
	}

	return append(allErrs, validateEntriesChange(spec.Incidents, previous.Incidents, path.Child("incidents"))...)
}

// validateIncidentController checks a write of the incident controller: new copies, resolved of a copy, a resolve.
func validateIncidentController(spec, old *v1alpha1.IncidentSpec, path *field.Path,
	incidentController string) field.ErrorList {
	if old == nil {
		return field.ErrorList{field.Forbidden(path, "only the API server creates an Incident")}
	}

	expected := withResolves(spec, old, incidentController)
	allErrs := addCopies(expected, spec, path, incidentController)

	if !equality.Semantic.DeepEqual(byKey(spec), byKey(expected)) {
		return append(allErrs, field.Forbidden(path, "the incident controller only adds copies with its agent to the "+
			"entries of a node or a node group, changes resolved of a copy, and changes resolved from false to true on "+
			"the impacts with validation tests"))
	}

	return allErrs
}

// withResolves returns old with resolved of spec on each copy, and on each impact with tests that spec resolves.
func withResolves(spec, old *v1alpha1.IncidentSpec, incidentController string) *v1alpha1.IncidentSpec {
	expected := old.DeepCopy()

	for i := range expected.Incidents {
		entry := &expected.Incidents[i]

		for j := range entry.Impact {
			impact := &entry.Impact[j]
			written := impactOf(spec, entry.Type, impact)

			switch {
			case written == nil:
			case isCopy(impact, incidentController):
				impact.Resolved = written.Resolved
			case len(impact.ValidationTests) > 0 && written.Resolved:
				impact.Resolved = true
			}
		}
	}

	return expected
}

// addCopies adds each new copy of spec in the entry of a node or a node group to expected, and checks it.
func addCopies(expected, spec *v1alpha1.IncidentSpec, path *field.Path, incidentController string) field.ErrorList {
	allErrs := field.ErrorList{}

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		current := slices.IndexFunc(expected.Incidents, func(e v1alpha1.IncidentEntry) bool {
			return e.Type == entry.Type
		})

		if current < 0 || slices.Contains(deviceTypes, entry.Type) {
			continue
		}

		for j := range entry.Impact {
			if impact := &entry.Impact[j]; isCopy(impact, incidentController) &&
				impactOf(expected, entry.Type, impact) == nil {
				expected.Incidents[current].Impact = append(expected.Incidents[current].Impact, *impact)
				allErrs = append(allErrs, validateIncidentImpact(impact, true,
					path.Child("incidents").Index(i).Child("impact").Index(j))...)
			}
		}
	}

	return allErrs
}

// isCopy reports whether impact is a copy: its agent is incidentController, the agent of the incident controller.
func isCopy(impact *v1alpha1.Impact, incidentController string) bool {
	return incidentController != "" && impact.Agent == incidentController
}

// byKey returns spec with the impacts of each entry in the order of their keys, for a compare that ignores the order.
func byKey(spec *v1alpha1.IncidentSpec) *v1alpha1.IncidentSpec {
	sorted := spec.DeepCopy()

	for i := range sorted.Incidents {
		slices.SortFunc(sorted.Incidents[i].Impact, func(a, b v1alpha1.Impact) int {
			return cmp.Or(cmp.Compare(a.Entity, b.Entity), cmp.Compare(a.Reason, b.Reason),
				cmp.Compare(a.Agent, b.Agent))
		})
	}

	return sorted
}

// impactOf returns the impact of spec in the entry of the type with the key of key: entity, reason and agent, or nil.
func impactOf(spec *v1alpha1.IncidentSpec, entryType v1alpha1.IncidentType, key *v1alpha1.Impact) *v1alpha1.Impact {
	for i := range spec.Incidents {
		if entry := &spec.Incidents[i]; entry.Type == entryType {
			for j := range entry.Impact {
				if impact := &entry.Impact[j]; sameKey(impact, key) {
					return impact
				}
			}
		}
	}

	return nil
}

// validateNodeMeta checks the Node of the spec: no change of the old Node, else required with a valid name and a UID.
func validateNodeMeta(nodeMeta, old *v1alpha1.NodeMeta, path *field.Path) field.ErrorList {
	switch {
	case old != nil && !equality.Semantic.DeepEqual(nodeMeta, old):
		return field.ErrorList{field.Forbidden(path, "nodeMeta is immutable once set")}
	case old != nil:
		return nil
	case nodeMeta == nil:
		return field.ErrorList{field.Required(path, "the name and the UID of the Node")}
	}

	allErrs := field.ErrorList{}
	if nodeMeta.UID == "" {
		allErrs = append(allErrs, field.Required(path.Child("uid"), "the UID of the Node"))
	}

	if nodeMeta.Name == "" {
		return append(allErrs, field.Required(path.Child("name"), "the name of the Node"))
	}

	for _, msg := range validation.IsDNS1123Subdomain(nodeMeta.Name) {
		allErrs = append(allErrs, field.Invalid(path.Child("name"), nodeMeta.Name, msg))
	}

	return allErrs
}

// validateEntries checks the entries: one for each type, at most MaxEntities impacts that are not copies, each entry.
func validateEntries(entries []v1alpha1.IncidentEntry, path *field.Path, incidentController string) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(entries) > MaxIncidentEntries {
		allErrs = append(allErrs, field.TooMany(path, len(entries), MaxIncidentEntries))
	}

	impacts := 0

	for i := range entries {
		entry := &entries[i]

		for j := range entry.Impact {
			if !isCopy(&entry.Impact[j], incidentController) {
				impacts++
			}
		}

		if slices.IndexFunc(entries[:i], func(e v1alpha1.IncidentEntry) bool { return e.Type == entry.Type }) >= 0 {
			allErrs = append(allErrs, field.Duplicate(path.Index(i).Child("type"), entry.Type))
		}

		allErrs = append(allErrs, validateEntry(entry, path.Index(i), incidentController)...)
	}

	if impacts > v1alpha1.MaxEntities {
		allErrs = append(allErrs, field.Invalid(path, impacts,
			fmt.Sprintf("an Incident has at most %d impacts", v1alpha1.MaxEntities)))
	}

	return allErrs
}

// validateEntry checks one entry: its type, its selector, its impacts, and one impact for each key.
func validateEntry(entry *v1alpha1.IncidentEntry, path *field.Path, incidentController string) field.ErrorList {
	allErrs := oneOf(string(entry.Type), incidentTypes, path.Child("type"))
	allErrs = append(allErrs, validateSelector(entry.Selector, entry.Type, path.Child("selector"))...)
	device := slices.Contains(deviceTypes, entry.Type)

	for j := range entry.Impact {
		impact := &entry.Impact[j]
		allErrs = append(allErrs, validateIncidentImpact(impact, device || isCopy(impact, incidentController),
			path.Child("impact").Index(j))...)

		if slices.ContainsFunc(entry.Impact[:j], func(other v1alpha1.Impact) bool { return sameKey(&other, impact) }) {
			allErrs = append(allErrs, field.Duplicate(path.Child("impact").Index(j),
				fmt.Sprintf("the entity %q, the reason %q and the agent %q", impact.Entity, impact.Reason,
					impact.Agent)))
		}
	}

	return allErrs
}

// validateSelector checks the selector of an entry: none for a device failure, else the node or the node group.
func validateSelector(selector *v1alpha1.EntitySelector, entryType v1alpha1.IncidentType,
	path *field.Path) field.ErrorList {
	device := slices.Contains(deviceTypes, entryType)

	switch {
	case device && selector != nil:
		return field.ErrorList{field.Forbidden(path, "a device failure has no selector")}
	case device:
		return nil
	case selector == nil:
		return field.ErrorList{field.Required(path, "the node or the node group of the failure")}
	case selector.Kind != entityKindOf(entryType):
		return field.ErrorList{field.NotSupported(path.Child("kind"), selector.Kind,
			[]string{entityKindOf(entryType)})}
	}

	return validateEntity(selector, path)
}

// validateIncidentImpact checks one impact: a device entity only for a device, its reason, agent, ladder and tests.
func validateIncidentImpact(impact *v1alpha1.Impact, device bool, path *field.Path) field.ErrorList {
	allErrs := validateImpactEntity(impact.Entity, device, path.Child("entity"))
	allErrs = append(allErrs, validateReasonName(impact.Reason, path.Child("reason"))...)
	allErrs = append(allErrs, validateAgent(impact.Agent, path.Child("agent"))...)
	allErrs = append(allErrs, validateRecoveryLadder(impact.RecoveryLadder, path.Child("recoveryLadder"))...)

	return append(allErrs, validateTests(impact.ValidationTests, path.Child("validationTests"))...)
}

// validateImpactEntity checks the entity of an impact: kind/match for a device failure or a copy, else empty.
func validateImpactEntity(entity string, device bool, path *field.Path) field.ErrorList {
	selector, ok := v1alpha1.SelectorOf(entity)

	switch {
	case !device && entity != "":
		return field.ErrorList{field.Forbidden(path, "the entity of a node or a node-group failure is its selector")}
	case !device:
		return nil
	case entity == "":
		return field.ErrorList{field.Required(path, "the faulty device, as kind/match")}
	case !ok || !lowercase.MatchString(selector.Kind):
		return field.ErrorList{field.Invalid(path, entity, "must be kind/match with a kind in lowercase letters, "+
			"such as gpu/GPU-0")}
	case len(selector.Kind) > MaxTokenLength || len(selector.Match) > MaxLabelLength:
		return field.ErrorList{field.Invalid(path, entity, fmt.Sprintf(
			"the kind has at most %d bytes, and the match at most %d", MaxTokenLength, MaxLabelLength))}
	}

	return nil
}

// validateEntity checks the kind and the match of an entity: the kind is required, and both have their limits.
func validateEntity(entity *v1alpha1.EntitySelector, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if entity.Kind == "" {
		allErrs = append(allErrs, field.Required(path.Child("kind"), "the kind of the entity"))
	}

	allErrs = append(allErrs, maxLength(entity.Kind, MaxTokenLength, path.Child("kind"))...)

	return append(allErrs, maxLength(entity.Match, MaxLabelLength, path.Child("match"))...)
}

// validateEntriesChange checks that each old entry stays with its selector, and each old impact with its ladder.
func validateEntriesChange(entries, old []v1alpha1.IncidentEntry, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for i := range old {
		previous := &old[i]

		current := slices.IndexFunc(entries, func(e v1alpha1.IncidentEntry) bool { return e.Type == previous.Type })
		if current < 0 {
			allErrs = append(allErrs, field.Forbidden(path, fmt.Sprintf("the entry %s stays", previous.Type)))

			continue
		}

		if !equality.Semantic.DeepEqual(entries[current].Selector, previous.Selector) {
			allErrs = append(allErrs, field.Forbidden(path.Index(current).Child("selector"),
				"the selector is immutable"))
		}

		impacts := path.Index(current).Child("impact")

		for j := range previous.Impact {
			key := &previous.Impact[j]
			written := slices.IndexFunc(entries[current].Impact, func(impact v1alpha1.Impact) bool {
				return sameKey(&impact, key)
			})

			switch {
			case written < 0:
				allErrs = append(allErrs, field.Forbidden(impacts, fmt.Sprintf("the impact of the entity %q, the "+
					"reason %q and the agent %q stays: the list only grows", key.Entity, key.Reason, key.Agent)))
			case !slices.Equal(entries[current].Impact[written].RecoveryLadder, key.RecoveryLadder):
				allErrs = append(allErrs, field.Forbidden(impacts.Index(written).Child("recoveryLadder"), fmt.Sprintf(
					"the recovery ladder of the entity %q, the reason %q and the agent %q is immutable", key.Entity,
					key.Reason, key.Agent)))
			}
		}
	}

	return allErrs
}

// sameKey reports whether two impacts have the same key: the entity, the reason and the agent.
func sameKey(a, b *v1alpha1.Impact) bool {
	return a.Entity == b.Entity && a.Reason == b.Reason && a.Agent == b.Agent
}

// entityKindOf returns the kind of the entity of the selector of a node or a node-group entry of the type.
func entityKindOf(entryType v1alpha1.IncidentType) string {
	if slices.Contains(nodeGroupTypes, entryType) {
		return v1alpha1.EntityKindNodeGroup
	}

	return v1alpha1.EntityKindNode
}
