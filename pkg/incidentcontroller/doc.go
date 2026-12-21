// Package incidentcontroller implements the incident controller. It resolves the faults that a passed validation ends.
//
// An agent sends an incident with validation tests once, and does not send it again. The API server sets
// autoResolveOnValidation on its impacts. The agent never resolves them, so the controller does.
//
// A pass acts when the Incident is not deleted, its response is not paused, and Remediated is Succeeded at the
// generation of the Incident. Then the remediation plan covered each impact of the selected entry, and their
// validation passed. The plan of the pass is the open impacts with autoResolveOnValidation of the selected entry.
//
// The apply sets resolved to true on them with server-side apply and force, as the field manager incident-controller.
// Each apply also has the earlier resolved impacts with autoResolveOnValidation: an apply removes a field that its
// manager does not send again. The apply has the resourceVersion of the read, so it never writes over a newer version.
//
// The controller has no status section: its output is the spec. The API server lets it change only resolved from
// false to true, on the impacts with autoResolveOnValidation.
package incidentcontroller
