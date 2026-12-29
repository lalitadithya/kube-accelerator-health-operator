package validation

import (
	"cmp"
	"fmt"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// MaxIncidentEntries is the most entries of an Incident: one for each entry type.
const MaxIncidentEntries = 6

// The writers of the spec of an Incident.
const (
	// APIServer is the API server: its incident service writes the entries, and keeps responsePaused.
	APIServer Writer = "APIServer"
	// User is each other identity, which changes only responsePaused.
	User Writer = "User"
	// IncidentController is the incident controller, which writes the copies and resolves the impacts with tests.
	IncidentController Writer = "IncidentController"
)

// The types of the entries of an Incident, by the entity of the entry.
var (
	// entryTypes are the types of the entries of an Incident.
	entryTypes = []string{
		string(incidentv1alpha1.IncidentTypeDeviceFailed),
		string(incidentv1alpha1.IncidentTypeDeviceDegraded),
		string(incidentv1alpha1.IncidentTypeNodeFailed),
		string(incidentv1alpha1.IncidentTypeNodeDegraded),
		string(incidentv1alpha1.IncidentTypeNodeGroupFailed),
		string(incidentv1alpha1.IncidentTypeNodeGroupDegraded),
	}

	// deviceTypes are the types of the device entries.
	deviceTypes = []incidentv1alpha1.IncidentType{
		incidentv1alpha1.IncidentTypeDeviceFailed,
		incidentv1alpha1.IncidentTypeDeviceDegraded,
	}

	// nodeGroupTypes are the types of the node-group entries.
	nodeGroupTypes = []incidentv1alpha1.IncidentType{
		incidentv1alpha1.IncidentTypeNodeGroupFailed,
		incidentv1alpha1.IncidentTypeNodeGroupDegraded,
	}
)

// Writer is the writer of the spec of an Incident, as the identity of the request shows it.
type Writer string

// ValidateIncidentSpec checks a write of the spec of an Incident by writer; old is nil for a create.
func ValidateIncidentSpec(
	spec *incidentv1alpha1.IncidentSpec,
	old *incidentv1alpha1.IncidentSpec,
	writer Writer,
	incidentController string,
) field.ErrorList {
	path := field.NewPath("spec")

	if errs := validateCounts(spec, path.Child("incidents")); len(errs) > 0 {
		return errs
	}

	if old != nil {
		if errs := validateCounts(old, field.NewPath("oldSpec", "incidents")); len(errs) > 0 {
			return errs
		}
	}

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

	if !apiequality.Semantic.DeepEqual(spec, expected) {
		return field.ErrorList{field.Forbidden(path, "a user changes only responsePaused")}
	}

	return nil
}

// validateCounts returns at once the error of more than MaxIncidentEntries entries, or MaxEntities impacts in an entry.
func validateCounts(spec *incidentv1alpha1.IncidentSpec, path *field.Path) field.ErrorList {
	if len(spec.Incidents) > MaxIncidentEntries {
		return field.ErrorList{field.TooMany(path, len(spec.Incidents), MaxIncidentEntries)}
	}

	for i := range spec.Incidents {
		impacts := len(spec.Incidents[i].Impact)
		if impacts > incidentv1alpha1.MaxEntities {
			return field.ErrorList{field.TooMany(path.Index(i).Child("impact"), impacts, incidentv1alpha1.MaxEntities)}
		}
	}

	return nil
}

// validateIngest checks a write of the API server: the entries, the node, no change of responsePaused, a list grows.
func validateIngest(
	spec *incidentv1alpha1.IncidentSpec,
	old *incidentv1alpha1.IncidentSpec,
	path *field.Path,
	incidentController string,
) field.ErrorList {
	previous := old
	if previous == nil {
		previous = &incidentv1alpha1.IncidentSpec{}
	}

	allErrs := validateEntries(spec.Incidents, path.Child("incidents"), incidentController)
	allErrs = append(allErrs, validateNodeMeta(spec.NodeMeta, previous.NodeMeta, path.Child("nodeMeta"))...)

	if spec.ResponsePaused != previous.ResponsePaused {
		allErrs = append(allErrs, field.Forbidden(path.Child("responsePaused"), "only a user changes it"))
	}

	allErrs = append(allErrs, validateEntriesChange(spec.Incidents, previous.Incidents, path.Child("incidents"))...)

	return append(allErrs, validateReopenCounts(spec, previous, path.Child("incidents"))...)
}

// validateReopenCounts checks the reopen count of each impact: 0 when new, else kept, or one more when it opens again.
func validateReopenCounts(spec, old *incidentv1alpha1.IncidentSpec, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]

		for j := range entry.Impact {
			impact := &entry.Impact[j]
			countPath := path.Index(i).Child("impact").Index(j).Child("reopenCount")
			stored := impactOf(old, entry.Type, impact)

			if stored == nil {
				if impact.ReopenCount != 0 {
					allErrs = append(allErrs, field.Invalid(countPath, impact.ReopenCount, "a new impact has the count 0"))
				}

				continue
			}

			kept := impact.ReopenCount == stored.ReopenCount
			opensAgain := stored.Resolved && !impact.Resolved
			raisedByOne := impact.ReopenCount == stored.ReopenCount+1

			if kept || opensAgain && raisedByOne {
				continue
			}

			allErrs = append(allErrs, field.Invalid(
				countPath,
				impact.ReopenCount,
				fmt.Sprintf("must stay %d, or be %d when the impact opens again", stored.ReopenCount, stored.ReopenCount+1),
			))
		}
	}

	return allErrs
}

// validateIncidentController checks a write of the incident controller: new copies, a copy change, a resolve.
func validateIncidentController(
	spec *incidentv1alpha1.IncidentSpec,
	old *incidentv1alpha1.IncidentSpec,
	path *field.Path,
	incidentController string,
) field.ErrorList {
	if old == nil {
		return field.ErrorList{field.Forbidden(path, "only the API server creates an Incident")}
	}

	expected := withResolves(spec, old, incidentController)
	allErrs := addCopies(expected, spec, path, incidentController)

	if !apiequality.Semantic.DeepEqual(byKey(spec), byKey(expected)) {
		return append(allErrs, field.Forbidden(
			path,
			"the incident controller only adds copies with its agent, changes resolved, and refreshes copies",
		))
	}

	return allErrs
}

// withResolves returns old with the resolved and the refresh of spec on each copy, and the resolves of spec with tests.
func withResolves(spec, old *incidentv1alpha1.IncidentSpec, incidentController string) *incidentv1alpha1.IncidentSpec {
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
				refreshCopy(spec, entry.Type, impact, written)
			case len(impact.ValidationTests) > 0 && written.Resolved:
				impact.Resolved = true
			}
		}
	}

	return expected
}

// refreshCopy takes the count and the tests of written into copied when written has a new count: the sum of spec.
func refreshCopy(
	spec *incidentv1alpha1.IncidentSpec,
	entryType incidentv1alpha1.IncidentType,
	copied *incidentv1alpha1.Impact,
	written *incidentv1alpha1.Impact,
) {
	sourcesCount := incidentv1alpha1.CopyReopenCount(spec, entryType, copied.Entity, copied.Reason)

	refreshed := written.ReopenCount > copied.ReopenCount && written.ReopenCount == sourcesCount
	if refreshed {
		copied.ReopenCount = written.ReopenCount
		copied.ValidationTests = written.ValidationTests
	}
}

// addCopies adds each new copy of spec in the entry of a node or a node group to expected, and checks it.
func addCopies(
	expected *incidentv1alpha1.IncidentSpec,
	spec *incidentv1alpha1.IncidentSpec,
	path *field.Path,
	incidentController string,
) field.ErrorList {
	allErrs := field.ErrorList{}
	entriesPath := path.Child("incidents")

	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		current := entryIndex(expected.Incidents, entry.Type)

		if current < 0 || slices.Contains(deviceTypes, entry.Type) {
			continue
		}

		impactsPath := entriesPath.Index(i).Child("impact")

		for j := range entry.Impact {
			impact := &entry.Impact[j]
			newCopy := isCopy(impact, incidentController) && impactOf(expected, entry.Type, impact) == nil

			if !newCopy {
				continue
			}

			expected.Incidents[current].Impact = append(expected.Incidents[current].Impact, *impact)
			allErrs = append(allErrs, validateIncidentImpact(impact, true, impactsPath.Index(j))...)

			sourcesCount := incidentv1alpha1.CopyReopenCount(spec, entry.Type, impact.Entity, impact.Reason)
			if impact.ReopenCount != sourcesCount {
				allErrs = append(allErrs, field.Invalid(
					impactsPath.Index(j).Child("reopenCount"),
					impact.ReopenCount,
					fmt.Sprintf("a new copy has the sum of the counts of its sources: %d", sourcesCount),
				))
			}
		}
	}

	return allErrs
}

// isCopy reports whether impact is a copy: its agent is incidentController, the agent of the incident controller.
func isCopy(impact *incidentv1alpha1.Impact, incidentController string) bool {
	return incidentController != "" && impact.Agent == incidentController
}

// byKey returns spec with the impacts of each entry in the order of their keys, for a compare that ignores the order.
func byKey(spec *incidentv1alpha1.IncidentSpec) *incidentv1alpha1.IncidentSpec {
	sorted := spec.DeepCopy()

	for i := range sorted.Incidents {
		slices.SortFunc(sorted.Incidents[i].Impact, func(impact, otherImpact incidentv1alpha1.Impact) int {
			return cmp.Or(
				cmp.Compare(impact.Entity, otherImpact.Entity),
				cmp.Compare(impact.Reason, otherImpact.Reason),
				cmp.Compare(impact.Agent, otherImpact.Agent),
			)
		})
	}

	return sorted
}

// impactOf returns the impact of spec in the entry of the type with the key of key: entity, reason and agent, or nil.
func impactOf(
	spec *incidentv1alpha1.IncidentSpec,
	entryType incidentv1alpha1.IncidentType,
	key *incidentv1alpha1.Impact,
) *incidentv1alpha1.Impact {
	for i := range spec.Incidents {
		entry := &spec.Incidents[i]
		if entry.Type != entryType {
			continue
		}

		for j := range entry.Impact {
			impact := &entry.Impact[j]
			if sameKey(impact, key) {
				return impact
			}
		}
	}

	return nil
}

// validateNodeMeta checks the Node of the spec: no change of the old Node, else required with a valid name and a UID.
func validateNodeMeta(nodeMeta, old *incidentv1alpha1.NodeMeta, path *field.Path) field.ErrorList {
	switch {
	case old != nil && !apiequality.Semantic.DeepEqual(nodeMeta, old):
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
func validateEntries(
	entries []incidentv1alpha1.IncidentEntry,
	path *field.Path,
	incidentController string,
) field.ErrorList {
	allErrs := field.ErrorList{}
	impactCount := 0

	for i := range entries {
		entry := &entries[i]
		entryPath := path.Index(i)

		for j := range entry.Impact {
			if !isCopy(&entry.Impact[j], incidentController) {
				impactCount++
			}
		}

		repeated := entryIndex(entries, entry.Type) < i
		if repeated {
			allErrs = append(allErrs, field.Duplicate(entryPath.Child("type"), entry.Type))
		}

		allErrs = append(allErrs, validateEntry(entry, entryPath, incidentController)...)
	}

	if impactCount > incidentv1alpha1.MaxEntities {
		allErrs = append(allErrs, field.Invalid(
			path,
			impactCount,
			fmt.Sprintf("an Incident has at most %d impacts", incidentv1alpha1.MaxEntities),
		))
	}

	return allErrs
}

// validateEntry checks one entry: its type, its selector, its impacts, and one impact for each key.
func validateEntry(entry *incidentv1alpha1.IncidentEntry, path *field.Path, incidentController string) field.ErrorList {
	allErrs := oneOf(string(entry.Type), entryTypes, path.Child("type"))
	allErrs = append(allErrs, validateSelector(entry.Selector, entry.Type, path.Child("selector"))...)
	device := slices.Contains(deviceTypes, entry.Type)
	impactsPath := path.Child("impact")

	for j := range entry.Impact {
		impact := &entry.Impact[j]
		impactPath := impactsPath.Index(j)
		deviceEntity := device || isCopy(impact, incidentController)
		allErrs = append(allErrs, validateIncidentImpact(impact, deviceEntity, impactPath)...)

		repeated := impactIndex(entry.Impact, impact) < j
		if repeated {
			allErrs = append(allErrs, field.Duplicate(
				impactPath,
				fmt.Sprintf("the entity %q, the reason %q and the agent %q", impact.Entity, impact.Reason, impact.Agent),
			))
		}
	}

	return allErrs
}

// validateSelector checks the selector of an entry: none for a device entry, else the node or the node group.
func validateSelector(
	selector *incidentv1alpha1.EntitySelector,
	entryType incidentv1alpha1.IncidentType,
	path *field.Path,
) field.ErrorList {
	device := slices.Contains(deviceTypes, entryType)

	switch {
	case device && selector != nil:
		return field.ErrorList{field.Forbidden(path, "a device entry has no selector")}
	case device:
		return nil
	case selector == nil:
		return field.ErrorList{field.Required(path, "the node or the node group of the entry")}
	case selector.Kind != entityKindOf(entryType):
		return field.ErrorList{field.NotSupported(path.Child("kind"), selector.Kind, []string{entityKindOf(entryType)})}
	}

	return validateEntity(selector, path)
}

// validateIncidentImpact checks one impact: a device entity only for a device, its reason, agent, ladder and tests.
func validateIncidentImpact(impact *incidentv1alpha1.Impact, device bool, path *field.Path) field.ErrorList {
	allErrs := validateImpactEntity(impact.Entity, device, path.Child("entity"))
	allErrs = append(allErrs, validateReasonName(impact.Reason, path.Child("reason"))...)
	allErrs = append(allErrs, validateAgent(impact.Agent, path.Child("agent"))...)
	allErrs = append(allErrs, validateRecoveryLadder(impact.RecoveryLadder, path.Child("recoveryLadder"))...)

	return append(allErrs, validateTests(impact.ValidationTests, path.Child("validationTests"))...)
}

// validateImpactEntity checks the entity of an impact: kind/match for a device entry or a copy, else empty.
func validateImpactEntity(entity string, device bool, path *field.Path) field.ErrorList {
	selector, ok := incidentv1alpha1.SelectorOf(entity)

	switch {
	case !device && entity != "":
		return field.ErrorList{field.Forbidden(path, "the entity of a node or a node-group entry is its selector")}
	case !device:
		return nil
	case entity == "":
		return field.ErrorList{field.Required(path, "the device of the impact, as kind/match")}
	case !ok || !lowercase.MatchString(selector.Kind):
		return field.ErrorList{field.Invalid(
			path,
			entity,
			"must be kind/match with a kind in lowercase letters, such as gpu/GPU-0",
		)}
	case len(selector.Kind) > MaxTokenLength || len(selector.Match) > MaxLabelLength:
		return field.ErrorList{field.Invalid(
			path,
			entity,
			fmt.Sprintf("the kind has at most %d bytes, and the match at most %d", MaxTokenLength, MaxLabelLength),
		)}
	}

	return nil
}

// validateEntity checks the kind and the match of an entity: the kind is required, and both have their limits.
func validateEntity(entity *incidentv1alpha1.EntitySelector, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if entity.Kind == "" {
		allErrs = append(allErrs, field.Required(path.Child("kind"), "the kind of the entity"))
	}

	allErrs = append(allErrs, maxLength(entity.Kind, MaxTokenLength, path.Child("kind"))...)

	return append(allErrs, maxLength(entity.Match, MaxLabelLength, path.Child("match"))...)
}

// validateEntriesChange checks that each old entry stays with its selector, and each old impact with its ladder.
func validateEntriesChange(entries, old []incidentv1alpha1.IncidentEntry, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for i := range old {
		previous := &old[i]

		current := entryIndex(entries, previous.Type)
		if current < 0 {
			allErrs = append(allErrs, field.Forbidden(path, fmt.Sprintf("the entry %s stays", previous.Type)))

			continue
		}

		entryPath := path.Index(current)

		if !apiequality.Semantic.DeepEqual(entries[current].Selector, previous.Selector) {
			allErrs = append(allErrs, field.Forbidden(entryPath.Child("selector"), "the selector is immutable"))
		}

		impactsPath := entryPath.Child("impact")

		for j := range previous.Impact {
			key := &previous.Impact[j]
			written := impactIndex(entries[current].Impact, key)

			switch {
			case written < 0:
				allErrs = append(allErrs, field.Forbidden(
					impactsPath,
					fmt.Sprintf(
						"the impact of the entity %q, the reason %q and the agent %q stays",
						key.Entity,
						key.Reason,
						key.Agent,
					),
				))
			case !slices.Equal(entries[current].Impact[written].RecoveryLadder, key.RecoveryLadder):
				allErrs = append(allErrs, field.Forbidden(
					impactsPath.Index(written).Child("recoveryLadder"),
					fmt.Sprintf(
						"the recovery ladder of the entity %q, the reason %q and the agent %q is immutable",
						key.Entity,
						key.Reason,
						key.Agent,
					),
				))
			}
		}
	}

	return allErrs
}

// entryIndex returns the index of the first entry of the type in entries, or -1.
func entryIndex(entries []incidentv1alpha1.IncidentEntry, entryType incidentv1alpha1.IncidentType) int {
	for i := range entries {
		if entries[i].Type == entryType {
			return i
		}
	}

	return -1
}

// impactIndex returns the index of the first impact with the key of key in impacts, or -1.
func impactIndex(impacts []incidentv1alpha1.Impact, key *incidentv1alpha1.Impact) int {
	for i := range impacts {
		if sameKey(&impacts[i], key) {
			return i
		}
	}

	return -1
}

// sameKey reports whether two impacts have the same key: the entity, the reason and the agent.
func sameKey(impact, otherImpact *incidentv1alpha1.Impact) bool {
	return impact.Entity == otherImpact.Entity &&
		impact.Reason == otherImpact.Reason &&
		impact.Agent == otherImpact.Agent
}

// entityKindOf returns the kind of the entity of the selector of a node or a node-group entry of the type.
func entityKindOf(entryType incidentv1alpha1.IncidentType) string {
	if slices.Contains(nodeGroupTypes, entryType) {
		return incidentv1alpha1.EntityKindNodeGroup
	}

	return incidentv1alpha1.EntityKindNode
}
