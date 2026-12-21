package validation

import (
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
func ValidateIncidentSpec(spec, old *v1alpha1.IncidentSpec, writer Writer) field.ErrorList {
	path := field.NewPath("spec")

	if writer != APIServer {
		if old == nil {
			return field.ErrorList{field.Forbidden(path, "only the API server creates an Incident")}
		}

		before := old.DeepCopy()
		before.ResponsePaused = spec.ResponsePaused

		if !equality.Semantic.DeepEqual(spec, before) {
			return field.ErrorList{field.Forbidden(path, "a user changes only responsePaused")}
		}

		return nil
	}

	previous := old
	if previous == nil {
		previous = &v1alpha1.IncidentSpec{}
	}

	allErrs := validateEntries(spec.Incidents, path.Child("incidents"))
	allErrs = append(allErrs, validateNodeMeta(spec.NodeMeta, previous.NodeMeta, old == nil, path.Child("nodeMeta"))...)

	if spec.ResponsePaused != previous.ResponsePaused {
		allErrs = append(allErrs, field.Forbidden(path.Child("responsePaused"), "only a user changes it"))
	}

	return append(allErrs, validateEntriesChange(spec.Incidents, previous.Incidents, path.Child("incidents"))...)
}

// validateNodeMeta checks the Node of the spec: required on a create, a valid name and a UID, and no change once set.
func validateNodeMeta(nodeMeta, old *v1alpha1.NodeMeta, create bool, path *field.Path) field.ErrorList {
	switch {
	case old != nil && !equality.Semantic.DeepEqual(nodeMeta, old):
		return field.ErrorList{field.Forbidden(path, "nodeMeta is immutable once set")}
	case old != nil:
		return nil
	case nodeMeta == nil && create:
		return field.ErrorList{field.Required(path, "the name and the UID of the Node")}
	case nodeMeta == nil:
		return nil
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

// validateEntries checks the entries: one for each type, at most MaxEntities impacts in all, and each entry.
func validateEntries(entries []v1alpha1.IncidentEntry, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(entries) > MaxIncidentEntries {
		allErrs = append(allErrs, field.TooMany(path, len(entries), MaxIncidentEntries))
	}

	impacts := 0

	for i := range entries {
		entry := &entries[i]
		impacts += len(entry.Impact)

		if slices.IndexFunc(entries[:i], func(e v1alpha1.IncidentEntry) bool { return e.Type == entry.Type }) >= 0 {
			allErrs = append(allErrs, field.Duplicate(path.Index(i).Child("type"), entry.Type))
		}

		allErrs = append(allErrs, validateEntry(entry, path.Index(i))...)
	}

	if impacts > v1alpha1.MaxEntities {
		allErrs = append(allErrs, field.Invalid(path, impacts,
			fmt.Sprintf("an Incident has at most %d impacts", v1alpha1.MaxEntities)))
	}

	return allErrs
}

// validateEntry checks one entry: its type, its selector, its impacts, and one open impact for each fault.
func validateEntry(entry *v1alpha1.IncidentEntry, path *field.Path) field.ErrorList {
	allErrs := oneOf(string(entry.Type), incidentTypes, path.Child("type"))
	device := slices.Contains(deviceTypes, entry.Type)
	allErrs = append(allErrs, validateSelector(entry.Selector, entry.Type, device, path.Child("selector"))...)

	for j := range entry.Impact {
		allErrs = append(allErrs, validateIncidentImpact(&entry.Impact[j], device, path.Child("impact").Index(j))...)
	}

	return append(allErrs, validateOpenImpacts(entry.Impact, path.Child("impact"))...)
}

// validateSelector checks the selector of an entry: none for a device failure, else the node or the node group.
func validateSelector(selector *v1alpha1.EntitySelector, entryType v1alpha1.IncidentType, device bool,
	path *field.Path) field.ErrorList {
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

// validateOpenImpacts checks that an entity has at most one open impact for each reason and agent.
func validateOpenImpacts(impacts []v1alpha1.Impact, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for j := range impacts {
		impact := &impacts[j]
		if impact.Resolved {
			continue
		}

		if slices.ContainsFunc(impacts[:j], func(other v1alpha1.Impact) bool {
			return !other.Resolved && other.Reason == impact.Reason && other.Agent == impact.Agent &&
				equality.Semantic.DeepEqual(other.Entity, impact.Entity)
		}) {
			allErrs = append(allErrs, field.Forbidden(path.Index(j),
				"the entity already has an open impact with this reason and agent"))
		}
	}

	return allErrs
}

// validateIncidentImpact checks one impact: the entity of a device failure only, its ladder, its reason, its agent.
func validateIncidentImpact(impact *v1alpha1.Impact, device bool, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	switch {
	case device && impact.Entity == nil:
		allErrs = append(allErrs, field.Required(path.Child("entity"), "the faulty device"))
	case !device && impact.Entity != nil:
		allErrs = append(allErrs, field.Forbidden(path.Child("entity"),
			"the entity of a node or a node-group failure is its selector"))
	case device && (impact.Entity.Kind == v1alpha1.EntityKindNode ||
		impact.Entity.Kind == v1alpha1.EntityKindNodeGroup):
		allErrs = append(allErrs, field.Invalid(path.Child("entity", "kind"), impact.Entity.Kind,
			"must be a device kind"))
	}

	if impact.Entity != nil {
		allErrs = append(allErrs, validateEntity(impact.Entity, path.Child("entity"))...)
	}

	allErrs = append(allErrs, validateRecoveryLadder(impact.RecoveryLadder, path.Child("recoveryLadder"))...)
	allErrs = append(allErrs, maxLength(impact.Reason, MaxReasonLength, path.Child("reason"))...)

	if impact.Agent == "" {
		allErrs = append(allErrs, field.Required(path.Child("agent"), "the reporter that owns the impact"))
	}

	return append(allErrs, maxLength(impact.Agent, MaxNameLength, path.Child("agent"))...)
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

// validateEntriesChange checks that each old entry stays in its place, and that its impacts only grow.
func validateEntriesChange(entries, old []v1alpha1.IncidentEntry, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for i := range old {
		if i >= len(entries) || entries[i].Type != old[i].Type {
			allErrs = append(allErrs, field.Forbidden(path.Index(i), "an entry stays in its place"))

			continue
		}

		if !equality.Semantic.DeepEqual(entries[i].Selector, old[i].Selector) {
			allErrs = append(allErrs, field.Forbidden(path.Index(i).Child("selector"), "the selector is immutable"))
		}

		allErrs = append(allErrs, validateImpactsChange(entries[i].Impact, old[i].Impact,
			path.Index(i).Child("impact"))...)
	}

	return allErrs
}

// validateImpactsChange checks that each old impact stays in its place, and keeps its entity, agent, reason and ladder.
func validateImpactsChange(impacts, old []v1alpha1.Impact, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for j := range old {
		previous := &old[j]
		if j >= len(impacts) {
			allErrs = append(allErrs, field.Forbidden(path.Index(j), "an impact stays in its place"))

			continue
		}

		impact := &impacts[j]
		if !equality.Semantic.DeepEqual(impact.Entity, previous.Entity) || impact.Agent != previous.Agent {
			allErrs = append(allErrs, field.Forbidden(path.Index(j), "an impact stays in its place, with its "+
				"entity and its agent"))
		}

		if previous.Reason != "" && impact.Reason != previous.Reason {
			allErrs = append(allErrs, field.Forbidden(path.Index(j).Child("reason"),
				"the reason is immutable once set"))
		}

		if len(previous.RecoveryLadder) > 0 && !equality.Semantic.DeepEqual(impact.RecoveryLadder,
			previous.RecoveryLadder) {
			allErrs = append(allErrs, field.Forbidden(path.Index(j).Child("recoveryLadder"),
				"the recovery ladder is immutable once set"))
		}
	}

	return allErrs
}

// entityKindOf returns the kind of the entity of the selector of a node or a node-group entry of the type.
func entityKindOf(entryType v1alpha1.IncidentType) string {
	if slices.Contains(nodeGroupTypes, entryType) {
		return v1alpha1.EntityKindNodeGroup
	}

	return v1alpha1.EntityKindNode
}
