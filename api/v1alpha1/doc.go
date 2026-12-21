// Package v1alpha1 holds the v1alpha1 API of the accelerator health pipeline.
//
// Each kind is a custom resource in the group accelerator-health.node.x-k8s.io. The apiserver can also serve the
// Incidents and the IncidentReports in its own group.
//
// Each node or node group has at most one Incident: its failures and the progress of the pipeline. The incident
// service writes the spec from the agent reports, and the incident controller resolves the faults that a validation
// ends. An IncidentReport keeps one report of an agent.
//
// Each stage writes its data in its status section, and its state only in its condition: Quarantined, Drained or
// Remediated. A stage reads another stage only through its condition, and acts only when the stage before it is done
// for the generation.
//
// For each stage, the PipelinePolicy rule with the highest priority that matches and has the section of the stage
// decides. With no such rule, or with `enabled: false`, the stage and the later stages write nothing. Circuit breakers
// limit the quarantines.
//
// A RemediationRequest asks a remediation plugin for one recovery action. A ValidationRequest runs ValidationTests,
// such as after a remediation, or for a LifecyclePolicy.
//
// Known gaps: the core does not support node groups and DrainRequests yet.
//
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.v1alpha1
package v1alpha1
