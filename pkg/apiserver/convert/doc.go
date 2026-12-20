// Package convert converts the incidents of the incident gRPC API to the API types: the IncidentReports, and the
// recovery ladders of the Incidents.
//
// The enums keep the names of the gRPC API. proto3 sends no value for 0, so an incident with no field set is a
// CRITICAL fault of a DEVICE. A status number that the gRPC API does not name keeps its number, and the validation of
// the apiserver refuses it.
//
// Each measurement is the JSON form of its google.protobuf.Any, with no whitespace. protojson adds random whitespace,
// so that no program depends on its bytes. The conversion removes it, so the size of a measurement is the same in
// each program. The JSON form needs the type of the message: the package imports the well-known types. A measurement
// of an unknown type or with bad data is an error. A start time outside the years 0 to 9999 of a metav1.Time is an
// error too.
//
// Each IncidentReport gets a new UUID name, also the report of a resend.
package convert
