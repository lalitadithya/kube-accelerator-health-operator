// Package grpcvalidation holds the validation of the incident gRPC API, as a gRPC interceptor. It runs after the
// authorization, which gives the node, the agent and the subresource of a call, and before the rate limits. Thus an
// invalid call takes no token, and does not get to the handler.
//
// The interceptor checks each incident, also an INFO and a dry run. One bad incident refuses the call, and
// the refusal names its reason. With self-info, an incident that is not INFO gets PermissionDenied. A node group as a
// scope is Unimplemented. Each other refusal is InvalidArgument:
//
//   - the check of the IncidentReport of the incident, such as its reason, its status and its measurements;
//   - a CRITICAL or WARNING incident with no step that has an action;
//   - an incident with no impact, or an impact with a label;
//   - an impact with the scope NODE that does not name the node of the call with the kind node;
//   - an impact with the scope DEVICE with the kind node, or with no ID and no name;
//   - one entity twice for a reason, and one reason twice with one status.
//
// The checks read no state. The handler checks what needs the live Incident.
package grpcvalidation
