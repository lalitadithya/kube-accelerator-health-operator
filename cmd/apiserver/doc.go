// Command apiserver serves the APIs of the accelerator health pipeline: the incident gRPC API, the preflight webhook,
// and in the MongoDB and PostgreSQL modes the aggregated API of the Incidents and the IncidentReports.
//
// The blank import of package logfields registers the JSON log format, with the module and the version on each line.
package main
