// Package v1alpha1 holds the v1alpha1 API of the accelerator health pipeline.
//
// Each kind is a custom resource in the group accelerator-health.node.x-k8s.io, but the DeviceConfiguration is a file.
// The apiserver can also serve the Incidents and the IncidentReports.
//
// Each node has at most one Incident: its failures and the progress of the pipeline. The incident service writes the
// spec from the agent reports, and the incident controller resolves the faults that a validation ends.
//
// Each stage writes its data in its status section, and its state in its condition: Quarantined, Drained or
// Remediated.
//
// For each stage, the PipelinePolicy rule with the highest priority that matches and has the section of the stage
// decides. With no such rule, or with `enabled: false`, the stage and the later stages write nothing.
//
// A RemediationRequest asks a remediation plugin for one recovery action. A ValidationRequest runs ValidationTests.
//
// Known gaps: the core does not use these parts of the API yet:
//   - node groups;
//   - DrainRequests;
//   - LifecyclePolicies: the runs on new nodes, the periodic and postflight runs, the readiness criteria, the
//     batches of nodes, the gangs of pods and the preemption of a run;
//   - the environment of a test group: its conditions (EnvironmentReady, EnvironmentReleased, Busy, NotUsable)
//     and the patch of the pods;
//   - the publication and the localization of the faults of a ValidationRequest;
//   - the status of the policies.
//
// +k8s:openapi-gen=true
// +k8s:openapi-model-package=io.x-k8s.node.accelerator-health.v1alpha1
package v1alpha1
