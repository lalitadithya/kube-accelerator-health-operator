// Package convert converts the incidents of the incident gRPC API to the API types. It makes the IncidentReports, the
// recovery ladders of the Incidents, and the entity of each impact. The entity is the node of the call for the scope
// NODE, else the device by its kind and its ID or name. The node and the agent of a report come from the call, not
// from the incident.
//
// The enums keep the names of the gRPC API. proto3 sends no value for 0, so an incident with no field set has the
// unknown status and scope. The validation of the apiserver refuses them, and a number that the API does not name.
//
// Each measurement is the JSON form of its google.protobuf.Any, with no whitespace. protojson adds random whitespace,
// so that no program depends on its bytes. The conversion removes it, so the size of a measurement is the same in
// each program. The JSON form needs the type of the message: the package imports the well-known types. A measurement
// of an unknown type or with bad data is an error.
//
// Each IncidentReport gets a new UUID name, also the report of a resend.
package convert
