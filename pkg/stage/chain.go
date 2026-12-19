package stage

// This file holds the code of the chain of the stages. A stage reads the other stages only through their conditions and
// the spec of the Incident, never through their sections. A stage acts only when the condition of the stage before it
// has the generation of the Incident. Each stage records its condition for each new generation, also when the
// condition does not change. Thus the stage after it goes on.

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// CaughtUp reports whether the condition conditionType of incident has the generation of incident: the stage of the
// condition decided on the current spec. Step 1 of a stage calls it for the condition of the stage before it. A stage
// with no such condition did not decide yet. The record of that condition queues the next pass of each stage.
func CaughtUp(incident *v1alpha1.Incident, conditionType string) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

	return condition != nil && condition.ObservedGeneration == incident.Generation
}

// ConditionChanged reports whether step 5 records condition: its status, its reason or its message differs from the
// current condition of its type. It also records a condition when the current condition has an older generation. A
// condition with no type changes nothing.
func ConditionChanged(incident *v1alpha1.Incident, condition metav1.Condition) bool {
	if condition.Type == "" {
		return false
	}

	current := meta.FindStatusCondition(incident.Status.Conditions, condition.Type)

	return current == nil || current.Status != condition.Status || current.Reason != condition.Reason ||
		current.Message != condition.Message || current.ObservedGeneration != incident.Generation
}

// CurrentCondition returns the condition conditionType of incident, or a condition with no type when it has none. A
// pass that keeps the state of its stage returns this condition. The record then gives it the generation of the
// Incident.
func CurrentCondition(incident *v1alpha1.Incident, conditionType string) metav1.Condition {
	if condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType); condition != nil {
		return *condition
	}

	return metav1.Condition{}
}

// OpenEntries returns the failures of spec that are not resolved: the entries with the status True or Unknown.
func OpenEntries(spec *v1alpha1.IncidentSpec) []v1alpha1.IncidentEntry {
	var open []v1alpha1.IncidentEntry

	for _, entry := range spec.Incidents {
		if entry.Status != metav1.ConditionFalse {
			open = append(open, entry)
		}
	}

	return open
}

// NeedsFullDrain reports whether a failure of entries needs a drain of the whole node: a failure of another type than
// DeviceFailed and DeviceDegraded, or an impact that needs the whole node (see nodeImpact). A resolved failure keeps
// its type, so after the resolution the drain stage reads from the spec whether the failures needed the whole node.
// The incident service gives the type NodeFailed or NodeDegraded to a failure of a device whose recovery acts on the
// node.
func NeedsFullDrain(entries []v1alpha1.IncidentEntry) bool {
	return slices.ContainsFunc(entries, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Type != v1alpha1.IncidentTypeDeviceFailed && entry.Type != v1alpha1.IncidentTypeDeviceDegraded ||
			slices.ContainsFunc(entry.Impact, nodeImpact)
	})
}

// nodeImpact reports whether impact needs a drain of the whole node: an impact on the node, or a recovery ladder whose
// first step has an action at another scope than a device, such as a reboot. The remediation stage acts on the node
// for such a step. Thus a drain of the scope covers each action of the remediation, and the remediation stage checks
// no scope. A first step with no action recovers nothing.
// NVSentinel: fault-remediation/pkg/reconciler/drain_scope.go: drainCoversAction
func nodeImpact(impact v1alpha1.Impact) bool {
	if impact.Selector.Kind == v1alpha1.EntityKindNode {
		return true
	}

	if len(impact.RecoveryLadder) == 0 {
		return false
	}

	step := impact.RecoveryLadder[0]

	return step.Action != "" && step.Scope != v1alpha1.ScopeDevice
}

// DrainScope returns what a drain moves for the failures entries: the pods of the whole node (full, see
// NeedsFullDrain), or the pods of the devices of the failures. It reads only the spec, and it covers each action that
// the remediation stage can take for the failures. No entry gives no device and no full drain. The failure types and
// the recovery ladders replace the scoped actions of NVSentinel.
//
// The drain stage drains the scope of the open failures. A resolved failure has no impact left, so it gives no
// device: after the resolution, only the types of the failures can widen a drain. An open failure of a device that
// names no device gives an error: a partial drain cannot find its pods, and the drain retries, as in NVSentinel.
// NVSentinel: commons/pkg/drain/drain.go: PartialDrainEntity
func DrainScope(entries []v1alpha1.IncidentEntry) (devices []v1alpha1.EntitySelector, full bool, err error) {
	if NeedsFullDrain(entries) {
		return nil, true, nil
	}

	var unnamed []string

	for _, entry := range entries {
		if len(entry.Impact) == 0 && entry.Status != metav1.ConditionFalse {
			unnamed = append(unnamed, string(entry.Type))
		}

		for _, impact := range entry.Impact {
			if !slices.Contains(devices, impact.Selector) {
				devices = append(devices, impact.Selector)
			}
		}
	}

	if len(unnamed) > 0 {
		return nil, false, fmt.Errorf("the open failure %s names no device, so a partial drain cannot find its pods",
			strings.Join(unnamed, ", "))
	}

	slices.SortFunc(devices, func(a, b v1alpha1.EntitySelector) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Match, b.Match))
	})

	return devices, false, nil
}
