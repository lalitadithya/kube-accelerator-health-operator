// Package grpcvalidation validates the incident gRPC API in a gRPC interceptor. It runs after the authorization, which
// gives the node, agent and subresource of a call, and before the rate limits. Thus an invalid call takes no token.
//
// First, it checks the call size before any conversion: at most MaxIncidents incidents, each with at most MaxImpacts
// impacts and the report counts, and each measurement at most MaxEncodedMeasurementBytes. Then one bad incident, also
// an INFO or a dry run, refuses the call with its reason. With self-info, a non-INFO incident gets PermissionDenied,
// and a node group is Unimplemented. Each other refusal is InvalidArgument:
//
//   - a failed IncidentReport check;
//   - a CRITICAL or WARNING incident with no action in its ladder;
//   - no impact, or an impact with a label;
//   - a NODE impact with another node, or with a kind other than node;
//   - a DEVICE impact with the kind node, or with no ID or name;
//   - a device ID or name with characters other than letters, digits and `. _ : - /`, or with `..`;
//   - one entity twice for a reason, and one reason twice with one status.
//
// The checks read no state. The handler checks what needs the live Incident.
package grpcvalidation
