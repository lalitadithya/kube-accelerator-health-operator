package cache

import (
	"sync"
	"unique"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// handles holds a handle of each shared string, so that package unique keeps its one copy for the life of the process.
var handles sync.Map

// share returns the one shared copy of value: a string of a small set, such as a reason or a condition type.
func share[S ~string](value S) S {
	if value == "" {
		return value
	}

	handle := unique.Make(string(value))
	handles.LoadOrStore(handle, struct{}{})

	return S(handle.Value())
}

// shareStrings replaces each string of values with its shared copy.
func shareStrings(values []string) {
	for i := range values {
		values[i] = share(values[i])
	}
}

// shareMap returns a copy of values with the shared copy of each key and value, or nil for nil.
func shareMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}

	shared := make(map[string]string, len(values))
	for key, value := range values {
		shared[share(key)] = share(value)
	}

	return shared
}

// shareTypeMeta shares the kind and the API version of an object.
func shareTypeMeta(typeMeta *metav1.TypeMeta) {
	typeMeta.Kind = share(typeMeta.Kind)
	typeMeta.APIVersion = share(typeMeta.APIVersion)
}

// shareOwners shares the API version and the kind of each owner, but not its name or its UID.
func shareOwners(owners []metav1.OwnerReference) {
	for i := range owners {
		owners[i].APIVersion = share(owners[i].APIVersion)
		owners[i].Kind = share(owners[i].Kind)
	}
}

// shareConditions shares the type, the status and the reason of each condition, but not its message.
func shareConditions(conditions []metav1.Condition) {
	for i := range conditions {
		conditions[i].Type = share(conditions[i].Type)
		conditions[i].Status = share(conditions[i].Status)
		conditions[i].Reason = share(conditions[i].Reason)
	}
}

// shareSelector shares the kind of the entity of selector, but not its match.
func shareSelector(selector *incidentv1alpha1.EntitySelector) {
	if selector != nil {
		selector.Kind = share(selector.Kind)
	}
}

// shareLadder shares the scope and the action of each recovery step.
func shareLadder(ladder []incidentv1alpha1.RecoveryStep) {
	for i := range ladder {
		ladder[i].Scope = share(ladder[i].Scope)
		ladder[i].Action = share(ladder[i].Action)
	}
}

// shareRequests shares the type, the entry type, the agent and the reason of each stage request, but not its entity.
func shareRequests(requests []incidentv1alpha1.StageRequest) {
	for i := range requests {
		requests[i].Type = share(requests[i].Type)
		requests[i].IncidentType = share(requests[i].IncidentType)
		requests[i].Agent = share(requests[i].Agent)
		requests[i].Reason = share(requests[i].Reason)
	}
}

// shareIncident shares the strings of small sets of a cached Incident: no name, UID, entity, match or message.
func shareIncident(incident *incidentv1alpha1.Incident) {
	shareTypeMeta(&incident.TypeMeta)

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		entry.Type = share(entry.Type)
		shareSelector(entry.Selector)

		for j := range entry.Impact {
			impact := &entry.Impact[j]
			impact.Reason = share(impact.Reason)
			impact.Agent = share(impact.Agent)
			shareLadder(impact.RecoveryLadder)
			shareStrings(impact.ValidationTests)
		}
	}

	shareConditions(incident.Status.Conditions)
	shareQuarantine(incident.Status.Quarantine)
	shareDrain(incident.Status.Drain)

	shareLogCollection(incident.Status.LogCollection)

	shareRemediation(incident.Status.Remediation)
}

// shareQuarantine shares the plan, the policy, the rule and the requests of the quarantine section, with its parts.
func shareQuarantine(quarantine *incidentv1alpha1.QuarantineStatus) {
	if quarantine == nil {
		return
	}

	quarantine.Policy = share(quarantine.Policy)
	quarantine.Rule = share(quarantine.Rule)
	shareRequests(quarantine.Requests)

	plan := quarantine.Plan
	if plan == nil {
		return
	}

	plan.Operation = share(plan.Operation)
	plan.Type = share(plan.Type)

	for i := range plan.Taints {
		plan.Taints[i].Key = share(plan.Taints[i].Key)
		plan.Taints[i].Value = share(plan.Taints[i].Value)
		plan.Taints[i].Effect = share(plan.Taints[i].Effect)
	}

	for i := range plan.Labels {
		plan.Labels[i].Key = share(plan.Labels[i].Key)
		plan.Labels[i].Value = share(plan.Labels[i].Value)
	}
}

// shareDrain shares the plan and the requests of the drain section, with the pod policies, but no device match.
func shareDrain(drain *incidentv1alpha1.DrainStatus) {
	if drain == nil {
		return
	}

	drain.Policy = share(drain.Policy)
	shareRequests(drain.Requests)

	plan := drain.Plan
	if plan == nil {
		return
	}

	plan.Type = share(plan.Type)

	for i := range plan.Devices {
		shareSelector(&plan.Devices[i])
	}

	for i := range plan.Policies {
		policy := &plan.Policies[i]
		shareStrings(policy.Namespaces)
		shareLabelSelector(policy.PodSelector)
		shareStrings(policy.OwnerKinds)
		policy.Mode = share(policy.Mode)
	}
}

// shareLabelSelector shares the keys, the operators and the values of a pod selector of a rule.
func shareLabelSelector(selector *metav1.LabelSelector) {
	if selector == nil {
		return
	}

	selector.MatchLabels = shareMap(selector.MatchLabels)

	for i := range selector.MatchExpressions {
		expression := &selector.MatchExpressions[i]
		expression.Key = share(expression.Key)
		expression.Operator = share(expression.Operator)
		shareStrings(expression.Values)
	}
}

// shareLogCollection shares the policy and the plan of the log collection section.
func shareLogCollection(logCollection *incidentv1alpha1.LogCollectionStatus) {
	if logCollection == nil {
		return
	}

	logCollection.Policy = share(logCollection.Policy)

	if logCollection.Plan != nil {
		logCollection.Plan.Type = share(logCollection.Plan.Type)
	}
}

// shareRemediation shares the plan and the requests of the remediation section, but no target match.
func shareRemediation(remediation *incidentv1alpha1.RemediationStatus) {
	if remediation == nil {
		return
	}

	remediation.Policy = share(remediation.Policy)
	shareRequests(remediation.Requests)

	plan := remediation.Plan
	if plan == nil {
		return
	}

	plan.Type = share(plan.Type)

	for i := range plan.Targets {
		target := &plan.Targets[i]
		shareSelector(&target.Entity)
		shareLadder(target.RecoveryLadder)
		shareStrings(target.Tests)
	}

	plan.Parameters = shareMap(plan.Parameters)
	shareStrings(plan.Tests)
}

// shareRemediationRequest shares the strings of small sets of a cached RemediationRequest: no name, match or message.
func shareRemediationRequest(remediationRequest *incidentv1alpha1.RemediationRequest) {
	shareTypeMeta(&remediationRequest.TypeMeta)
	shareOwners(remediationRequest.OwnerReferences)
	shareSelector(&remediationRequest.Spec.ImpactSelector)
	remediationRequest.Spec.RecoveryAction = share(remediationRequest.Spec.RecoveryAction)
	shareConditions(remediationRequest.Status.Conditions)
}

// shareValidationRequest shares the strings of small sets of a cached ValidationRequest: no name, node or message.
func shareValidationRequest(validationRequest *incidentv1alpha1.ValidationRequest) {
	shareTypeMeta(&validationRequest.TypeMeta)
	shareOwners(validationRequest.OwnerReferences)

	for i := range validationRequest.Spec.Targets {
		shareSelector(validationRequest.Spec.Targets[i].Selector)
		shareSelector(validationRequest.Spec.Targets[i].Device)
	}

	shareStrings(validationRequest.Spec.Tests)
	validationRequest.Spec.Trigger = share(validationRequest.Spec.Trigger)
	validationRequest.Spec.PriorityClassName = share(validationRequest.Spec.PriorityClassName)
	shareStrings(validationRequest.Spec.LocalizeBy)

	shareValidationStatus(&validationRequest.Status)
}

// shareValidationStatus shares the phases, the tests, the outcomes and the conditions of a ValidationRequest status.
func shareValidationStatus(status *incidentv1alpha1.ValidationRequestStatus) {
	status.Phase = share(status.Phase)

	for i := range status.TestGroups {
		group := &status.TestGroups[i]
		shareStrings(group.Tests)
		group.Phase = share(group.Phase)
		shareConditions(group.Conditions)

		for j := range group.Attempts {
			attempt := &group.Attempts[j]
			attempt.ObjectAPIVersion = share(attempt.ObjectAPIVersion)
			attempt.ObjectKind = share(attempt.ObjectKind)
			attempt.Phase = share(attempt.Phase)
			attempt.FailureReason = share(attempt.FailureReason)
		}
	}

	for i := range status.Results {
		status.Results[i].Test = share(status.Results[i].Test)
		status.Results[i].Outcome = share(status.Results[i].Outcome)
	}

	if status.Skipped != nil {
		shareStrings(status.Skipped.Tests)
	}

	shareConditions(status.Conditions)
}
