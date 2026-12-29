// Package grpcvalidation holds the validation of the incident gRPC API, as a gRPC interceptor. It runs after the
// authorization, which gives the node, the agent and the subresource of a call, and before the rate limits. Thus an
// invalid call takes no token.
//
// First, it checks the size of the call before any conversion: at most MaxIncidents incidents, each with at most
// MaxImpacts impacts and the counts of the report, and each measurement with at most MaxEncodedMeasurementBytes. Then
// one bad incident, also an INFO or a dry run, refuses the call with its reason. With self-info, an incident that is
// not INFO gets PermissionDenied, and a node group is Unimplemented. Each other refusal is InvalidArgument:
//
//   - the check of the IncidentReport, such as its reason and its measurements;
//   - a CRITICAL or WARNING incident with no action in its ladder;
//   - no impact, or an impact with a label;
//   - a NODE impact that is not the node of the call with the kind node;
//   - a DEVICE impact with the kind node, or with no ID and no name;
//   - a device ID or name with characters other than letters, digits and `. _ : - /`, or with `..`;
//   - one entity twice for a reason, and one reason twice with one status.
//
// The checks read no state. The handler checks what needs the live Incident.
package grpcvalidation
